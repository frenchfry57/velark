"""python -m unittest, with $VELARK_LIBRARY set to a library that was built with the feature kit."""

import re
import time
import unittest
from pathlib import Path

import velark
import velark_kit as kit


class Together(unittest.TestCase):
    def setUp(self):
        secret, self.server_key = velark.new_keys()
        self.server = kit.listen("127.0.0.1:0", secret, strangers=4)
        self.addCleanup(self.server.free)
        self.passed = {}

    def client(self):
        secret, key = velark.new_keys()
        client = kit.connect(self.server.local_address(), self.server_key, secret)
        self.addCleanup(client.free)
        self.assertEqual(self.wait(client, kit.CONNECTED).key, self.server_key)
        self.assertEqual(self.wait(self.server, kit.CONNECTED).key, key)
        return client

    def wait(self, node, kind):
        """The next event of this kind. Others stay for later."""
        passed, end = self.passed.setdefault(id(node), []), time.monotonic() + 10
        while True:
            for at, event in enumerate(passed):
                if event.kind == kind:
                    return passed.pop(at)
            self.assertLess(time.monotonic(), end, (kind, passed))
            passed += node.events(0.1)

    def enter(self, client, name="hall"):
        request = client.join(name, b"let me in")
        asked = self.wait(self.server, kit.JOIN_REQUEST)
        self.assertEqual((asked.name, asked.data), (name, b"let me in"))
        room, member = self.server.admit(asked.request)
        joined = self.wait(client, kit.JOINED)
        self.assertEqual((joined.request, joined.member), (request, member))
        return room, joined.room, member

    def test_a_room(self):
        a, b = self.client(), self.client()
        room, at_a, who_a = self.enter(a)
        self.server.set(room, 7, b"red")
        _, at_b, who_b = self.enter(b)
        for client in (a, b):
            state = self.wait(client, kit.STATE)
            self.assertEqual((state.item, state.data, state.value), (7, b"red", 0))
        self.server.set(room, 7, None)
        self.assertEqual(self.wait(a, kit.STATE).value, 1)
        self.assertEqual(sorted(b.members(at_b)), sorted([who_a, who_b]))

        # Only B learns of the first, so the second is what A hears of first.
        self.server.set(room, 8, b"ace", members=[who_b])
        card = self.wait(b, kit.STATE)
        if card.item == 7:
            card = self.wait(b, kit.STATE)
        self.assertEqual((card.item, card.data), (8, b"ace"))
        self.server.set(room, 9, b"two", members=[who_a])
        self.assertEqual(self.wait(a, kit.STATE).item, 9)

        a.send(at_a, b"\0hi")
        said = self.wait(self.server, kit.MESSAGE)
        self.assertEqual((said.room, said.member, said.data), (room, who_a, b"\0hi"))
        self.server.send_to_others(room, who_a, said.data)
        self.server.send_to(room, who_b, b"psst")
        self.server.send(room, b"all")
        heard = [self.wait(b, kit.MESSAGE) for _ in range(3)]
        self.assertEqual([(e.member, e.data) for e in heard],
                         [(who_a, b"\0hi"), (kit.SERVER, b"psst"), (kit.SERVER, b"all")])

        stream = a.open_stream(at_a, kit.DATA)
        self.assertTrue(a.push(stream, 1.5, b"x=1"))
        frame = self.wait(b, kit.STREAM)
        self.assertEqual((frame.member, frame.value, frame.data), (who_a, 1_500_000, b"x=1"))
        a.close_stream(stream)
        self.wait(b, kit.STREAM_CLOSED)

        # The server chooses who hears whom.
        self.server.hear(room, kit.DATA, kit.HEAR_TOO)
        stream = a.open_stream(at_a, kit.DATA)
        for data, route, heard in ((b"none", [], False), (b"b", [who_b], True), (b"all", None, True)):
            self.server.route(room, who_a, route)
            self.server.hear(room, kit.DATA, kit.HEAR_TOO)  # waits until the route is there
            self.assertTrue(a.push(stream, 0, data))
            passed = self.wait(self.server, kit.STREAM)
            self.assertEqual(passed.data, data)
            if heard:
                self.assertEqual(self.wait(b, kit.STREAM).data, data)
        self.server.route(room, who_a, [], stream=passed.stream)
        a.close_stream(stream)

        # What clients press is for the server alone, and each gets its own answer.
        self.server.hear(room, kit.DATA)
        self.assertTrue(a.push(a.open_stream(at_a, kit.DATA), 0, b"left"))
        press = self.wait(self.server, kit.STREAM)
        self.assertEqual((press.room, press.member, press.data), (room, who_a, b"left"))
        view = self.server.open_stream(room, kit.DATA, to=who_a)
        world = self.server.open_stream(room, kit.DATA)
        self.assertTrue(self.server.push(view, 0, b"you"))
        seen = self.wait(a, kit.STREAM)
        self.assertEqual((seen.member, seen.data), (kit.SERVER, b"you"))
        self.assertTrue(self.server.push(world, 0, b"all"))
        # Nothing of the input or of the view came to the other one before this.
        only = self.wait(b, kit.STREAM)
        self.assertEqual((only.member, only.data), (kit.SERVER, b"all"))

        b.leave(at_b)
        self.assertEqual(self.wait(self.server, kit.MEMBER_LEFT).member, who_b)
        self.server.kick(room, who_a, 9)
        self.assertEqual(self.wait(a, kit.REMOVED).code, 9)

    def test_a_room_that_stays(self):
        a = self.client()
        room = self.server.open_room("hall")
        self.assertEqual(self.server.open_room("hall"), room)
        for value in (b"red", b"blue"):
            self.server.set(room, 7, value)  # while nobody is there
            self.assertEqual(self.server.members(room), [])
            same, at_a, _ = self.enter(a)
            self.assertEqual(same, room)
            self.assertEqual(self.wait(a, kit.STATE).data, value)
            a.leave(at_a)
            self.wait(self.server, kit.MEMBER_LEFT)
        self.enter(a)
        self.server.close_room(room, 9)
        self.assertEqual(self.wait(a, kit.REMOVED).code, 9)
        with self.assertRaises(velark.VelarkError):
            self.server.close_room(room)
        with self.assertRaises(velark.VelarkError):
            a.open_room("hall")
        self.assertNotEqual(self.server.open_room("hall"), room)

    def test_calls(self):
        client = self.client()
        request = client.call(3, b"what?")
        call = self.wait(self.server, kit.CALL)
        self.assertEqual((call.method, call.data), (3, b"what?"))
        self.server.answer(call.request, b"that")
        answer = self.wait(client, kit.ANSWER)
        self.assertEqual((answer.request, answer.data), (request, b"that"))

        request = self.server.call(4, peer=call.peer)
        client.refuse(self.wait(client, kit.CALL).request, 500)
        failed = self.wait(self.server, kit.CALL_FAILED)
        self.assertEqual((failed.request, failed.code), (request, 500))
        self.assertIsInstance(failed.error, velark.VelarkError)

    def test_two_clients_meet(self):
        a, b, peers = self.client(), self.client(), []
        for client in (a, b):
            client.call(1)
            peers.append(self.wait(self.server, kit.CALL).peer)
        self.server.introduce(*peers)
        to_b, to_a = self.wait(a, kit.INTRODUCED), self.wait(b, kit.INTRODUCED)
        self.assertEqual((to_b.value, to_a.value), (1, 0))
        at_a, at_b = a.meet(to_b.request), b.meet(to_a.request)
        self.addCleanup(at_a.free)
        self.addCleanup(at_b.free)
        peer = self.wait(at_a, kit.CONNECTED)
        self.assertEqual(peer.key, to_b.key)
        self.assertEqual(self.wait(at_b, kit.CONNECTED).key, to_a.key)
        self.server.free()
        at_a.call(5, b"past the server", peer=peer.peer)
        self.assertEqual(self.wait(at_b, kit.CALL).data, b"past the server")
        at_a.free()
        self.assertEqual(self.wait(at_b, kit.DISCONNECTED).value, 0)

        with self.assertRaises(velark.VelarkError):
            a.decline(to_b.request)

    def test_a_file(self):
        client = self.client()
        file = bytes(i * i >> 7 & 255 for i in range(600_000))
        ours, at = client.open_pipe(b"a file"), 0
        offer = self.wait(self.server, kit.PIPE_OFFERED)
        self.assertEqual(offer.data, b"a file")
        self.server.accept_pipe(offer.request)
        got, end = b"", time.monotonic() + 20
        while len(got) < len(file):
            self.assertLess(time.monotonic(), end)
            if at < len(file):
                at = client.write_pipe(ours, file, at)
                if at == len(file):
                    client.finish_pipe(ours)
            self.assertFalse([e for e in client.events() if e.kind == kit.PIPE_ENDED])
            got += b"".join(e.data for e in self.server.events(0.01) if e.kind == kit.PIPE_DATA)
        self.assertTrue(got == file)
        ended = self.wait(client, kit.PIPE_ENDED)
        self.assertEqual((ended.request, ended.error), (ours, None))

        # And one from the server that nobody wants.
        ours = self.server.open_pipe(peer=offer.peer)
        client.stop_pipe(self.wait(client, kit.PIPE_OFFERED).request, 404)
        ended = self.wait(self.server, kit.PIPE_ENDED)
        while ended.request != ours:
            ended = self.wait(self.server, kit.PIPE_ENDED)
        self.assertEqual(ended.code, 404)
        with self.assertRaises(velark.VelarkError):
            self.server.write_pipe(ours, b"x")
        with self.assertRaises(ValueError):
            self.server.write_pipe(ours, b"x", 2)

    def test_mistakes_are_exceptions(self):
        client = self.client()
        with self.assertRaises(velark.VelarkError):
            client.refuse(99)
        with self.assertRaises(TypeError):
            kit.listen("127.0.0.1:0", velark.new_keys()[0], colour=3)
        with self.assertRaises(ValueError):
            self.server.allow(b"short")
        client.send(5, b"no such room")
        self.assertEqual(self.wait(client, kit.FAILED).room, 5)
        client.free()
        with self.assertRaises(ValueError):
            client.join("closed")


class Header(unittest.TestCase):
    def test_the_numbers_are_those_of_the_header(self):
        header = (Path(__file__).parent.parent / "include" / "velark_kit.h").read_text("utf8")
        numbers = {name: int(value) for name, value in
                   re.findall(r"^#define VELARK_(\w+) (\d+)", header, re.M)}
        kinds = [name for name in numbers if name.startswith("KIT_")]
        self.assertEqual(len(kinds), 29)
        for name in kinds:
            self.assertEqual(getattr(kit, name[4:]), numbers[name], name)
        for prefix, names in (("STREAM_", ("VOICE", "VIDEO", "DATA")),
                              ("", ("HEAR_OFF", "HEAR_TOO", "HEAR_ALONE")),
                              ("", ("ROUTE_EVERYONE", "ROUTE_ONLY")),
                              ("FRAME_", ("KEY", "DELTA", "DISPOSABLE")), ("", ("SERVER",))):
            for name in names:
                self.assertEqual(getattr(kit, name), numbers[prefix + name], name)
        settings = {name[5:].lower(): value for name, value in numbers.items()
                    if name.startswith("NODE_")}
        self.assertEqual(settings, kit._NODE)


if __name__ == "__main__":
    unittest.main()
