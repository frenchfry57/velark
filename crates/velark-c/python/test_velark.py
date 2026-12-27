"""python -m unittest, with $VELARK_LIBRARY set to the built library."""

import re
import time
import unittest
from pathlib import Path

import velark

CHANNELS = {1: velark.Channel(velark.LATEST, priority=0),
            2: velark.Channel(velark.RELIABLE, queue_bytes=1 << 20)}


class Together(unittest.TestCase):
    def setUp(self):
        self.server_secret, self.server_key = velark.new_keys()
        self.client_secret, self.client_key = velark.new_keys()
        self.server = velark.listen("127.0.0.1:0", self.server_secret, CHANNELS,
                                    allow=[self.client_key], max_sessions=8)
        self.client, self.session = velark.connect(
            self.server.local_address(), self.server_key, self.client_secret, CHANNELS,
            local="127.0.0.1:0")
        self.addCleanup(self.server.free)
        self.addCleanup(self.client.free)

    def until(self, enough):
        """Echo at the server and gather what the client hears."""
        heard, end = [], time.monotonic() + 10
        while not enough(heard):
            self.assertLess(time.monotonic(), end, heard[:5])
            for e in self.server.events(0.001):
                if e.kind == velark.MESSAGE:
                    self.assertTrue(self.server.send(e.session, e.channel, e.data))
                elif e.kind == velark.CONNECTED:
                    self.assertEqual(e.key, self.client_key)
            heard += self.client.events(0.001)
        return heard

    def test_everything_comes_back(self):
        connected = self.until(len)[0]
        self.assertEqual((connected.kind, connected.session, connected.key),
                         (velark.CONNECTED, self.session, self.server_key))
        sent = [b"", b"\0\xff\0", bytes(range(256)) * 200] + [b"%d" % n for n in range(500)]
        for data in sent:
            self.assertTrue(self.client.send(self.session, 2, data))
        heard = self.until(lambda heard: len(heard) == len(sent))
        self.assertEqual([e.data for e in heard], sent)
        stats = self.client.stats(self.session)
        self.assertGreater(stats["rtt_us"], 0)
        self.assertEqual(self.client.peer_address(self.session), self.server.local_address())
        self.client.close(self.session, 5)
        closed = list(self.client.events(1))
        self.assertEqual([(e.kind, e.reason) for e in closed], [(velark.CLOSED, velark.BY_US)])

    def test_a_full_queue_says_so(self):
        self.until(len)
        block, sent = bytes(60_000), 0
        while self.client.send(self.session, 2, block):
            sent += 1
            self.assertLess(sent, 100)
        self.assertGreater(sent, 10)
        self.until(lambda heard: len(heard) == sent)
        self.assertTrue(self.client.send(self.session, 2, block))

    def test_a_message_with_the_handshake(self):
        channels, token = {2: velark.Channel(velark.RELIABLE, early=True)}, None
        server = velark.listen("127.0.0.1:0", self.server_secret, channels, allow=[self.client_key])
        self.addCleanup(server.free)
        for _ in range(2):
            client, session = velark.connect_early(
                server.local_address(), self.server_key, self.client_secret, channels,
                message=(2, b"\0first"), token=token, local="127.0.0.1:0")
            self.addCleanup(client.free)
            self.assertIsNone(client.token(session))
            heard, end = [], time.monotonic() + 10
            while not (heard and client.token(session)):
                self.assertLess(time.monotonic(), end)
                list(client.events(0.001))
                heard += [e.data for e in server.events(0.001) if e.kind == velark.MESSAGE]
            self.assertEqual(heard, [b"\0first"])
            token = client.token(session)
        with self.assertRaises(ValueError):
            velark.connect_early("127.0.0.1:9", self.server_key, self.client_secret, channels, token=b"x")

    def test_mistakes_are_exceptions(self):
        with self.assertRaises(velark.VelarkError):
            self.client.send(self.session, 9, b"no such channel")
        with self.assertRaises(ValueError):
            self.server.allow(b"short")
        with self.assertRaises(TypeError):
            velark.Channel(velark.LATEST, colour=3)
        with self.assertRaises(velark.VelarkError):
            velark.listen("localhost:1", self.server_secret, CHANNELS)
        self.client.free()
        with self.assertRaises(ValueError):
            self.client.send(self.session, 1, b"closed")


class Header(unittest.TestCase):
    def test_the_numbers_are_those_of_the_header(self):
        header = (Path(__file__).parent.parent / "include" / "velark.h").read_text("utf8")
        numbers = {name: int(value) for name, value in
                   re.findall(r"^#define VELARK_(\w+) \(?(-?\d+)", header, re.M)}
        self.assertEqual(numbers["ABI"], velark.ABI)
        self.assertEqual(numbers["ERROR_FULL"], velark._FULL)
        self.assertEqual(numbers["ERROR_NOT_CONNECTED"], velark._NOT_CONNECTED)
        for name in ("UNORDERED", "LATEST", "RELIABLE"):
            self.assertEqual(numbers[name], getattr(velark, name))
        for name in ("CONNECTED", "MESSAGE", "CLOSED"):
            self.assertEqual(numbers["EVENT_" + name], getattr(velark, name))
        reasons = {"LOCAL": "BY_US", "PEER": "BY_PEER"}
        for name in ("LOCAL", "PEER", "IDLE", "HANDSHAKE_TIMEOUT", "PROTOCOL", "SUPERSEDED"):
            self.assertEqual(numbers["CLOSED_" + name], getattr(velark, reasons.get(name, name)))
        for prefix, table in (("CHANNEL_", velark._CHANNEL), ("", velark._SOCKET), ("STAT_", velark._STATS)):
            for name, value in table.items():
                self.assertEqual(numbers[prefix + name.upper()], value, name)


if __name__ == "__main__":
    unittest.main()
