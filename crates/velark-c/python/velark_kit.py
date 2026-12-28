"""Rooms, shared state, calls, streams and pipes for Python. Needs velark.py beside it, and a
library built with `cargo build --release -p velark-c --features kit`.

    import velark, velark_kit as kit

    server = kit.listen("127.0.0.1:0", server_secret, allow=[client_key])
    client = kit.connect(server.local_address(), server_key, client_secret)

    for event in server.events(wait=0.01):
        if event.kind == kit.JOIN_REQUEST: room, member = server.admit(event.request)
        if event.kind == kit.CALL: server.answer(event.request, b"the answer")

A node has a thread of its own for the network, and you take its events when you like. A node
must only be used by one thread at a time. velark_kit.h explains every event and function.
Experimental and unaudited, like the engine itself.
"""

import ctypes as c
from dataclasses import dataclass

import velark
from velark import VelarkError, _check, _key, _lib, _set

CONNECTED, DISCONNECTED, ENDED, FAILED = 1, 2, 3, 4
JOIN_REQUEST, JOINED, JOIN_FAILED = 5, 6, 7
MESSAGE, MEMBER_JOINED, MEMBER_LEFT, REMOVED, REJOINED, REJOIN_FAILED = 8, 9, 10, 11, 12, 13
STATE, RESYNCED = 14, 15
CALL, ANSWER, CALL_FAILED = 16, 17, 18
STREAM_OPENED, STREAM, STREAM_CLOSED, BITRATE, KEY_WANTED, QUALITY = 19, 20, 21, 22, 23, 24
PIPE_OFFERED, PIPE_DATA, PIPE_WRITABLE, PIPE_ENDED = 25, 26, 27, 28
INTRODUCED = 29
VOICE, VIDEO, DATA = 0, 1, 2
HEAR_OFF, HEAR_TOO, HEAR_ALONE = 0, 1, 2
ROUTE_EVERYONE, ROUTE_ONLY = 0, 1
KEY, DELTA, DISPOSABLE = 0, 1, 2
SERVER = 0

_NODE = {"sessions": 1, "sessions_per_key": 2, "strangers": 3, "strangers_per_address": 4,
         "idle_timeout_ms": 5, "message_bytes": 6, "calls": 7, "rooms": 8, "members": 9,
         "streams": 10, "incoming_streams": 11, "state_keys": 12, "state_bytes": 13,
         "state_rate": 14, "reconnect_ms": 15}
_NUMBERS = ("room", "peer", "value", "request", "member", "stream", "stream_kind", "number", "item",
            "method", "reason", "code")


class _Event(c.Structure):
    _fields_ = [("kind", c.c_uint32), ("error", c.c_int32), ("room", c.c_uint64),
                ("peer", c.c_uint64), ("value", c.c_uint64), ("request", c.c_uint32),
                ("member", c.c_uint32), ("stream", c.c_uint32), ("stream_kind", c.c_uint32),
                ("number", c.c_uint32), ("item", c.c_uint32), ("method", c.c_uint32),
                ("reason", c.c_uint32), ("code", c.c_uint32), ("reserved", c.c_uint32),
                ("data", c.c_void_p), ("len", c.c_size_t), ("name", c.c_void_p),
                ("name_len", c.c_size_t), ("key", c.c_uint8 * 32)]


def _declare():
    if not hasattr(_lib, "velark_node_next"):
        raise ImportError("this Velark library was built without the feature kit")
    i32, u32, u64, size, text, any_ = (c.c_int32, c.c_uint32, c.c_uint64, c.c_size_t, c.c_char_p,
                                       c.c_void_p)
    out, out32, out64 = c.POINTER(any_), c.POINTER(u32), c.POINTER(u64)
    for function, *arguments in [
        ("node_config_free", any_), ("node_config_set", any_, u32, u64),
        ("node_config_allow", any_, text), ("node_config_new", text),
        ("node_listen", any_, text, out), ("node_connect", any_, text, text, out),
        ("node_free", any_), ("node_next", any_, u32, c.POINTER(_Event)),
        ("node_local_address", any_, any_, size), ("node_allow", any_, text),
        ("node_revoke", any_, text, u32), ("node_disconnect", any_, u64, u32),
        ("node_join", any_, text, size, text, size, out32),
        ("node_open_room", any_, text, size, out64), ("room_close", any_, u64, u32),
        ("node_admit", any_, u32, out64, out32), ("node_turn_away", any_, u32, u32),
        ("room_send", any_, u64, text, size), ("room_send_to", any_, u64, u32, u32, text, size),
        ("room_send_to_others", any_, u64, u32, text, size), ("room_kick", any_, u64, u32, u32),
        ("room_leave", any_, u64), ("room_members", any_, u64, out32, size),
        ("room_set", any_, u64, u32, text, size), ("room_remove", any_, u64, u32),
        ("room_set_for", any_, u64, u32, text, size, out32, size),
        ("node_call", any_, u64, u32, text, size, u32, out32),
        ("node_answer", any_, u32, text, size), ("node_refuse", any_, u32, u32),
        ("room_open_stream", any_, u64, u32, out32), ("room_hear", any_, u64, u32, u32),
        ("room_open_stream_to", any_, u64, u32, u32, out32),
        ("room_route", any_, u64, u32, u32, any_, size),
        ("room_route_stream", any_, u64, u32, u32, u32, any_, size),
        ("stream_push", any_, u32, u64, u32, text, size), ("stream_close", any_, u32),
        ("node_open_pipe", any_, u64, text, size, out32), ("pipe_accept", any_, u32),
        ("pipe_write", any_, u32, any_, size, c.POINTER(size)), ("pipe_finish", any_, u32),
        ("pipe_stop", any_, u32, u32),
        ("node_introduce", any_, u64, u64), ("node_decline", any_, u32),
        ("node_meet", any_, u32, any_, c.POINTER(any_)),
    ]:
        f = getattr(_lib, "velark_" + function)
        f.argtypes, f.restype = arguments, i32
    _lib.velark_node_config_free.restype = _lib.velark_node_free.restype = None
    _lib.velark_node_config_new.restype = any_


_declare()


@dataclass(frozen=True)
class Event:
    """Only what velark_kit.h names for this kind is set."""

    kind: int
    data: bytes = b""
    name: str = ""
    key: bytes = b""
    error: VelarkError = None
    room: int = 0
    peer: int = 0
    value: int = 0
    request: int = 0
    member: int = 0
    stream: int = 0
    stream_kind: int = 0
    number: int = 0
    item: int = 0
    method: int = 0
    reason: int = 0
    code: int = 0


def _open(secret, allow, settings, start):
    config = _lib.velark_node_config_new(_key(secret))
    try:
        for name, value in settings.items():
            _check(_lib.velark_node_config_set(config, _set(_NODE, name), value))
        for key in allow:
            _check(_lib.velark_node_config_allow(config, _key(key)))
        at = c.c_void_p()
        _check(start(config, at))
        return Node(at)
    finally:
        _lib.velark_node_config_free(config)


def listen(local, secret, allow=(), **settings):
    """Open a server at an address like "0.0.0.0:7000" for the holders of the keys in `allow`."""
    return _open(secret, allow, settings,
                 lambda config, at: _lib.velark_node_listen(config, local.encode(), at))


def connect(remote, key, secret, **settings):
    """Start a client. Returns at once: a CONNECTED or ENDED event says how it went."""
    key = _key(key)
    return _open(secret, (), settings,
                 lambda config, at: _lib.velark_node_connect(config, remote.encode(), key, at))


class Node:
    """Made by `listen` and `connect`. Use it in a `with` block, or call `free`."""

    def __init__(self, at):
        self._at = at

    def _do(self, function, *arguments):
        if not self._at:
            raise ValueError("the node is closed")
        return _check(function(self._at, *arguments))

    def free(self):
        """End all sessions, tell the peers, and stop."""
        at, self._at = self._at, None
        if at:
            _lib.velark_node_free(at)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.free()

    def __del__(self):
        self.free()

    def events(self, wait=0.0):
        """All that happened. Waits up to so many seconds for the first."""
        event, ms = _Event(), max(0, min(int(wait * 1000), 0xFFFFFFFF))
        while self._do(_lib.velark_node_next, ms, event):
            ms = 0
            yield Event(
                event.kind,
                c.string_at(event.data, event.len) if event.len else b"",
                c.string_at(event.name, event.name_len).decode() if event.name_len else "",
                bytes(event.key) if event.kind in (CONNECTED, JOIN_REQUEST, INTRODUCED) else b"",
                VelarkError(event.error) if event.error else None,
                *(getattr(event, name) for name in _NUMBERS))

    def local_address(self):
        text = c.create_string_buffer(64)
        self._do(_lib.velark_node_local_address, text, 64)
        return text.value.decode()

    def allow(self, key):
        self._do(_lib.velark_node_allow, _key(key))

    def revoke(self, key, code=0):
        self._do(_lib.velark_node_revoke, _key(key), code)

    def disconnect(self, peer, code=0):
        self._do(_lib.velark_node_disconnect, peer, code)

    # ---- straight to another client ----

    def introduce(self, host, guest):
        """Server: suggest a direct connection to two clients, which both get INTRODUCED. In that
        connection `host` is the server, and `guest` its client."""
        self._do(_lib.velark_node_introduce, host, guest)

    def meet(self, request):
        """Client: go along with an INTRODUCED. This tells the other the address of this device.
        Returns a new node for the two, with the settings of this one. A CONNECTED event says that
        it is there, and ENDED that nothing comes of it. After a DISCONNECTED it is of no more use."""
        at = c.c_void_p()
        self._do(_lib.velark_node_meet, request, None, at)
        return Node(at)

    def decline(self, request):
        """Client: do not let the other wait."""
        self._do(_lib.velark_node_decline, request)

    # ---- rooms ----

    def open_room(self, name):
        """Server: the room of this name, which is made if there is none. It stays when its last
        member leaves, with its state, until `close_room`. Clients still ask to join it."""
        name, room = name.encode(), c.c_uint64()
        self._do(_lib.velark_node_open_room, name, len(name), room)
        return room.value

    def close_room(self, room, code=0):
        """Server: put everybody out, and end the room with its state."""
        self._do(_lib.velark_room_close, room, code)

    def join(self, name, ticket=b""):
        """Returns the `request` that JOINED or JOIN_FAILED will have."""
        name, ticket, request = name.encode(), bytes(ticket), c.c_uint32()
        self._do(_lib.velark_node_join, name, len(name), ticket, len(ticket), request)
        return request.value

    def admit(self, request):
        """Let somebody in. Returns the room and the member it became."""
        room, member = c.c_uint64(), c.c_uint32()
        self._do(_lib.velark_node_admit, request, room, member)
        return room.value, member.value

    def turn_away(self, request, code=0):
        self._do(_lib.velark_node_turn_away, request, code)

    def send(self, room, data):
        data = bytes(data)
        self._do(_lib.velark_room_send, room, data, len(data))

    def send_to(self, room, member, data, sender=SERVER):
        data = bytes(data)
        self._do(_lib.velark_room_send_to, room, sender, member, data, len(data))

    def send_to_others(self, room, sender, data):
        data = bytes(data)
        self._do(_lib.velark_room_send_to_others, room, sender, data, len(data))

    def kick(self, room, member, code=0):
        self._do(_lib.velark_room_kick, room, member, code)

    def leave(self, room):
        self._do(_lib.velark_room_leave, room)

    def members(self, room):
        found = (c.c_uint32 * 1024)()
        count = self._do(_lib.velark_room_members, room, found, len(found))
        return found[:count]

    def set(self, room, item, value, members=None):
        """Give an item of the shared state a value, or take it away with None. Only the given
        members learn of it, or all without any given."""
        if value is None:
            self._do(_lib.velark_room_remove, room, item)
        elif members is not None:
            value, members = bytes(value), list(members)
            numbers = (c.c_uint32 * len(members))(*members)
            self._do(_lib.velark_room_set_for, room, item, value, len(value), numbers, len(members))
        else:
            value = bytes(value)
            self._do(_lib.velark_room_set, room, item, value, len(value))

    # ---- calls ----

    def call(self, method, data=b"", within=5.0, peer=0):
        """Returns the `request` that ANSWER or CALL_FAILED will have."""
        data, request = bytes(data), c.c_uint32()
        self._do(_lib.velark_node_call, peer, method, data, len(data), int(within * 1000), request)
        return request.value

    def answer(self, request, data=b""):
        data = bytes(data)
        self._do(_lib.velark_node_answer, request, data, len(data))

    def refuse(self, request, code=0):
        self._do(_lib.velark_node_refuse, request, code)

    # ---- streams ----

    def open_stream(self, room, kind, to=None):
        """To the members of a room. A server may give one member that alone hears of it."""
        stream = c.c_uint32()
        if to is None:
            self._do(_lib.velark_room_open_stream, room, kind, stream)
        else:
            self._do(_lib.velark_room_open_stream_to, room, to, kind, stream)
        return stream.value

    def hear(self, room, kind, hear=HEAR_ALONE):
        """Server: get what members send in streams of this kind, by default alone."""
        self._do(_lib.velark_room_hear, room, kind, hear)

    def route(self, room, member, listeners=None, stream=None):
        """Server: only these members hear what `member` sends, nobody if there are none, and
        with None everyone does again. With the `stream` of an event only that one, and with
        SERVER as the member one of your own."""
        to = list(listeners or ())
        how = ROUTE_EVERYONE if listeners is None else ROUTE_ONLY
        where = (room, member) if stream is None else (room, member, stream)
        function = _lib.velark_room_route if stream is None else _lib.velark_room_route_stream
        self._do(function, *where, how, (c.c_uint32 * len(to))(*to), len(to))

    def push(self, stream, captured, data, frame=KEY):
        """Send a frame that was captured at so many seconds of a clock of your own. False if it
        was dropped because too much is waiting."""
        data = bytes(data)
        try:
            self._do(_lib.velark_stream_push, stream, int(captured * 1e6), frame, data, len(data))
        except VelarkError as error:
            if error.code != velark._FULL:
                raise
            return False
        return True

    def close_stream(self, stream):
        self._do(_lib.velark_stream_close, stream)

    # ---- pipes: files and all else that is large ----

    def open_pipe(self, label=b"", peer=0):
        """Returns the `request` that every event of this pipe will have. The other side gets
        PIPE_OFFERED with the label."""
        label, pipe = bytes(label), c.c_uint32()
        self._do(_lib.velark_node_open_pipe, peer, label, len(label), pipe)
        return pipe.value

    def accept_pipe(self, pipe):
        """Take what PIPE_OFFERED offers. PIPE_DATA follows until PIPE_ENDED."""
        self._do(_lib.velark_pipe_accept, pipe)

    def write_pipe(self, pipe, data, start=0):
        """Send `data` from `start` on, as much as there is room for. Returns where to go on. If
        that is not the end, do so at the next PIPE_WRITABLE."""
        data, taken = bytes(data), c.c_size_t()
        if not 0 <= start <= len(data):
            raise ValueError("start is outside the data")
        at = c.cast(c.c_char_p(data), c.c_void_p).value + start
        self._do(_lib.velark_pipe_write, pipe, at, len(data) - start, taken)
        return start + taken.value

    def finish_pipe(self, pipe):
        """That was all. PIPE_ENDED follows, without an error once the other side has all of it."""
        self._do(_lib.velark_pipe_finish, pipe)

    def stop_pipe(self, pipe, code=0):
        """Refuse an offer, or stop reading or writing."""
        self._do(_lib.velark_pipe_stop, pipe, code)
