"""Regression tests for petition disconnect and pairing behavior."""

import queue
import socket
import threading
import time
import unittest
from unittest.mock import patch

import depot


def tcp_socket_pair():
    """Create a connected loopback TCP server/client socket pair.

    Returns:
        tuple[socket.socket, socket.socket]: Accepted server and client sockets.
    """
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)

    client = socket.create_connection(listener.getsockname(), timeout=1)
    server, _ = listener.accept()
    listener.close()
    return server, client


class PairPetitionsTests(unittest.TestCase):
    """Exercise Depot pairing behavior with real loopback TCP sockets."""

    def run_pairer(self, pending_queue, stop_event, timeout=1.0):
        """Start the pairing worker and register cleanup for the test.

        Args:
            pending_queue: Queue supplied to the pairing worker.
            stop_event: Event used to stop the worker.
            timeout: Retained for compatibility; currently unused.

        Returns:
            threading.Thread: The started pairing worker.
        """
        thread = threading.Thread(
            target=depot.pair_petitions,
            args=(pending_queue, stop_event),
            daemon=True,
        )
        thread.start()
        self.addCleanup(self.stop_pairer, thread, stop_event)
        return thread

    def stop_pairer(self, thread, stop_event):
        """Stop a pairing worker and assert that it exits."""
        stop_event.set()
        thread.join(timeout=2.0)
        self.assertFalse(thread.is_alive())

    def test_disconnect_before_timeout_does_not_create_fake_rival(self):
        """A disconnected petitioner must not trigger fake-rival creation."""
        pending_queue = queue.Queue()
        stop_event = threading.Event()
        server, client = tcp_socket_pair()
        self.addCleanup(server.close)
        self.addCleanup(client.close)

        pending_queue.put((server, "Disconnected", "petition"))

        with patch.object(depot, "RIVAL_TIMEOUT", 0.2), \
             patch.object(depot, "create_fake_rival") as create_fake, \
             patch.object(depot, "judge") as judge, \
             patch.object(depot, "send_and_close") as send_and_close:
            self.run_pairer(pending_queue, stop_event)
            time.sleep(0.05)
            client.close()
            time.sleep(0.4)

            create_fake.assert_not_called()
            judge.assert_not_called()
            send_and_close.assert_not_called()

    def test_pairer_continues_and_pairs_live_clients_after_disconnect(self):
        """The pairing worker must continue after processing a disconnect."""
        pending_queue = queue.Queue()
        stop_event = threading.Event()
        disconnected_server, disconnected_client = tcp_socket_pair()
        live_server1, live_client1 = tcp_socket_pair()
        live_server2, live_client2 = tcp_socket_pair()
        for conn in (
            disconnected_server,
            disconnected_client,
            live_server1,
            live_client1,
            live_server2,
            live_client2,
        ):
            self.addCleanup(conn.close)

        paired = threading.Event()
        pair_result = {}

        def record_pair(first, second, _stop_event):
            """Record the pair selected by the pairing worker."""
            pair_result["first"] = first
            pair_result["second"] = second
            paired.set()

        pending_queue.put((disconnected_server, "Disconnected", "petition"))

        with patch.object(depot, "RIVAL_TIMEOUT", 0.2), \
             patch.object(depot, "adjudicate_pair", side_effect=record_pair):
            self.run_pairer(pending_queue, stop_event)
            time.sleep(0.05)
            disconnected_client.close()
            time.sleep(0.3)

            pending_queue.put((live_server1, "First", "petition one"))
            pending_queue.put((live_server2, "Second", "petition two"))

            self.assertTrue(paired.wait(1.0))
            self.assertEqual(pair_result["first"][1:], ("First", "petition one"))
            self.assertEqual(pair_result["second"][1:], ("Second", "petition two"))

    def test_live_waiter_still_creates_fake_rival_after_timeout(self):
        """A live waiter must still receive a fake rival after the timeout."""
        pending_queue = queue.Queue()
        stop_event = threading.Event()
        server, client = tcp_socket_pair()
        self.addCleanup(server.close)
        self.addCleanup(client.close)

        pending_queue.put((server, "Waiting", "petition"))
        adjudicated = threading.Event()
        fake_rival = (None, depot.FAKE_RIVAL_NAME, "worst petition")

        with patch.object(depot, "RIVAL_TIMEOUT", 0.1), \
             patch.object(depot, "create_fake_rival", return_value=fake_rival) as create_fake, \
             patch.object(depot, "adjudicate_pair") as adjudicate:
            adjudicate.side_effect = lambda *args: adjudicated.set()
            self.run_pairer(pending_queue, stop_event)

            self.assertTrue(adjudicated.wait(1.0))
            create_fake.assert_called_once_with()
            adjudicate.assert_called_once()


if __name__ == "__main__":
    unittest.main()
