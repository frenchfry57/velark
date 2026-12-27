"""velark-native for Python, without anything to install: needs this file and the library.

    import velark
    server_secret, server_key = velark.new_keys()
    client_secret, client_key = velark.new_keys()

    channels = {1: velark.Channel(velark.LATEST, priority=0), 2: velark.Channel(velark.RELIABLE)}
    server = velark.listen("127.0.0.1:0", server_secret, channels, allow=[client_key])
    client, session = velark.connect(server.local_address(), server_key, client_secret, channels)

    for event in client.events(wait=0.01):
        if event.kind == velark.MESSAGE: print(event.channel, event.data)

The library is looked for in $VELARK_LIBRARY, then beside this file. A socket must only be used
by one thread at a time, and timers only run inside `events`, so keep calling it.
Experimental and unaudited, like the engine itself.
"""

import ctypes as c
import os
import sys
from dataclasses import dataclass

ABI = 1
UNORDERED, LATEST, RELIABLE = 1, 2, 3
CONNECTED, MESSAGE, CLOSED = 1, 2, 3
BY_US, BY_PEER, IDLE, HANDSHAKE_TIMEOUT, PROTOCOL, SUPERSEDED = 1, 2, 3, 4, 5, 6

_NOT_CONNECTED, _FULL = -5, -8
_CHANNEL = {"priority": 1, "max_message": 2, "queue_bytes": 3, "max_age_ms": 4, "window": 5,
            "ordered": 6, "repair": 7, "early": 8, "prompt": 9}
_SOCKET = {"max_sessions": 1, "max_sessions_per_peer": 2, "max_strangers": 3,
           "max_strangers_per_host": 4, "session_queue_bytes": 5, "idle_timeout_ms": 6,
           "keepalive_ms": 7, "padding": 8}
_STATS = {"rtt_us": 1, "min_rtt_us": 2, "rtt_variation_us": 3, "loss_ppm": 4, "send_rate": 5,
          "queued_bytes": 6, "packets_sent": 7, "packets_received": 8, "packets_lost": 9,
          "messages_dropped": 10}


class _Event(c.Structure):
    _fields_ = [("kind", c.c_uint32), ("session", c.c_uint32), ("channel", c.c_uint32),
                ("reason", c.c_uint32), ("code", c.c_uint32), ("data", c.c_void_p),
                ("len", c.c_size_t), ("key", c.c_uint8 * 32)]


def _load():
    name = {"win32": "velark_c.dll", "darwin": "libvelark_c.dylib"}.get(sys.platform, "libvelark_c.so")
    beside = os.path.join(os.path.dirname(os.path.abspath(__file__)), name)
    lib = c.CDLL(os.environ.get("VELARK_LIBRARY") or beside)
    u32, u64, size, text, any_ = c.c_uint32, c.c_uint64, c.c_size_t, c.c_char_p, c.c_void_p
    out = c.POINTER(any_)
    # `bytes` go where the library only reads, and buffers where it writes.
    for function, *arguments in [
        ("key_generate", any_, any_), ("key_public", text, any_), ("config_free", any_),
        ("config_channel", any_, u32, u32), ("config_channel_set", any_, u32, u32, u64),
        ("config_set", any_, u32, u64), ("config_allow", any_, text), ("listen", any_, text, out),
        ("connect", any_, text, text, text, out, c.POINTER(u32)), ("free", any_),
        ("connect_early", any_, text, text, text, text, u32, text, size, out, c.POINTER(u32)),
        ("resume_token", any_, u32, any_),
        ("poll", any_, u32, c.POINTER(_Event)), ("send", any_, u32, u32, text, size),
        ("close", any_, u32, u32), ("allow", any_, text), ("revoke", any_, text),
        ("rebind", any_, text), ("stat", any_, u32, u32, c.POINTER(u64)),
        ("local_address", any_, any_, size), ("peer_address", any_, u32, any_, size),
        ("abi",), ("error_text", c.c_int32), ("config_new", text),
    ]:
        f = getattr(lib, "velark_" + function)
        f.argtypes, f.restype = arguments, c.c_int32
    lib.velark_config_free.restype = lib.velark_free.restype = None
    lib.velark_error_text.restype, lib.velark_config_new.restype = text, any_
    if lib.velark_abi() != ABI:
        raise ImportError("this Velark library does not fit velark.py")
    return lib


_lib = _load()


class VelarkError(Exception):
    """`code` is one of VELARK_ERROR_* in velark.h."""

    def __init__(self, code):
        super().__init__(_lib.velark_error_text(code).decode())
        self.code = code


def _check(code):
    if code < 0:
        raise VelarkError(code)
    return code


def _key(key):
    if len(key) != 32:
        raise ValueError("a key has 32 bytes")
    return bytes(key)


def _set(table, name):
    if name not in table:
        raise TypeError(f"no setting {name!r}, only {', '.join(table)}")
    return table[name]


def new_keys():
    """A new secret key and the public key that belongs to it."""
    secret, public = c.create_string_buffer(32), c.create_string_buffer(32)
    _check(_lib.velark_key_generate(secret, public))
    return secret.raw, public.raw


def public_key(secret):
    public = c.create_string_buffer(32)
    _check(_lib.velark_key_public(_key(secret), public))
    return public.raw


class Channel:
    """How a channel delivers, and any of: priority, max_message, queue_bytes, max_age_ms,
    window, ordered, repair, early, prompt. velark.h explains them."""

    def __init__(self, mode, **settings):
        self.mode = mode
        self.settings = [(_set(_CHANNEL, name), int(value)) for name, value in settings.items()]


@dataclass(frozen=True)
class Event:
    kind: int
    session: int
    channel: int = 0
    data: bytes = b""
    key: bytes = b""
    reason: int = 0
    code: int = 0


class _Config:
    def __init__(self, secret, channels, allow, settings):
        self.at = _lib.velark_config_new(_key(secret))
        try:
            for id, channel in channels.items():
                _check(_lib.velark_config_channel(self.at, id, channel.mode))
                for setting, value in channel.settings:
                    _check(_lib.velark_config_channel_set(self.at, id, setting, value))
            for name, value in settings.items():
                _check(_lib.velark_config_set(self.at, _set(_SOCKET, name), value))
            for key in allow:
                _check(_lib.velark_config_allow(self.at, _key(key)))
        except BaseException:
            self.__exit__()
            raise

    def __enter__(self):
        return self.at

    def __exit__(self, *_):
        _lib.velark_config_free(self.at)


def listen(local, secret, channels, allow=(), **settings):
    """Open a server at an address like "0.0.0.0:7000" for the holders of the keys in `allow`."""
    at = c.c_void_p()
    with _Config(secret, channels, allow, settings) as config:
        _check(_lib.velark_listen(config, local.encode(), at))
    return Socket(at)


def connect(remote, key, secret, channels, local=None, **settings):
    """Start a session with the holder of `key`. Returns at once: a CONNECTED or CLOSED event
    says how it went."""
    at, session = c.c_void_p(), c.c_uint32()
    with _Config(secret, channels, (), settings) as config:
        local = local and local.encode()
        _check(_lib.velark_connect(config, local, remote.encode(), _key(key), at, session))
    return Socket(at), session.value


def connect_early(remote, key, secret, channels, message=None, token=None, local=None, **settings):
    """The same, faster for those who were here before. The `message`, a channel and up to 1000
    bytes, travels with the handshake. Its channel needs `early=True` on both ends. With a `token`
    of an earlier session, see `Socket.token`, its answer takes one round trip and not two.
    Without one nothing is saved yet.

    CAREFUL: whoever steals the key of the server can read such a message later, and can make them
    up. Do not put secrets in it."""
    if token is not None and len(token) != 36:
        raise ValueError("a token has 36 bytes")
    channel, data = message or (0, None)
    data = None if data is None else bytes(data)
    at, session = c.c_void_p(), c.c_uint32()
    with _Config(secret, channels, (), settings) as config:
        local = local and local.encode()
        _check(_lib.velark_connect_early(config, local, remote.encode(), _key(key), token, channel,
                                         data, len(data or b""), at, session))
    return Socket(at), session.value


class Socket:
    """Made by `listen` and `connect`. Use it in a `with` block, or call `free`."""

    def __init__(self, at):
        self._at = at

    def _open(self):
        if not self._at:
            raise ValueError("the socket is closed")
        return self._at

    def free(self):
        """Close the socket. Peers are not told, so `close` their sessions first."""
        at, self._at = self._at, None
        if at:
            _lib.velark_free(at)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.free()

    def __del__(self):
        self.free()

    def events(self, wait=0.0):
        """All that happened. Waits up to so many seconds for the first."""
        event, ms = _Event(), max(0, min(int(wait * 1000), 0xFFFFFFFF))
        while _check(_lib.velark_poll(self._open(), ms, event)):
            ms = 0
            data = c.string_at(event.data, event.len) if event.len else b""
            key = bytes(event.key) if event.kind == CONNECTED else b""
            yield Event(event.kind, event.session, event.channel, data, key, event.reason, event.code)

    def send(self, session, channel, data):
        """False if too much is waiting: go through `events`, then try again."""
        data = bytes(data)
        code = _lib.velark_send(self._open(), session, channel, data, len(data))
        return code != _FULL and _check(code) == 0

    def token(self, session):
        """For the next `connect_early` to this server. It works once, for up to an hour. None if
        there is none: only connected sessions of `connect_early` have one."""
        token = c.create_string_buffer(36)
        code = _lib.velark_resume_token(self._open(), session, token)
        return None if code == _NOT_CONNECTED else _check(code) or token.raw

    def close(self, session, code=0):
        """End a session and tell the peer `code`."""
        _check(_lib.velark_close(self._open(), session, code))

    def allow(self, key):
        _check(_lib.velark_allow(self._open(), _key(key)))

    def revoke(self, key):
        _check(_lib.velark_revoke(self._open(), _key(key)))

    def rebind(self, local):
        _check(_lib.velark_rebind(self._open(), local.encode()))

    def stats(self, session):
        """Numbers about a session by name, such as rtt_us, loss_ppm and send_rate."""
        value, found = c.c_uint64(), {}
        for name, stat in _STATS.items():
            _check(_lib.velark_stat(self._open(), session, stat, value))
            found[name] = value.value
        return found

    def local_address(self):
        text = c.create_string_buffer(64)
        _check(_lib.velark_local_address(self._open(), text, 64))
        return text.value.decode()

    def peer_address(self, session):
        text = c.create_string_buffer(64)
        _check(_lib.velark_peer_address(self._open(), session, text, 64))
        return text.value.decode()
