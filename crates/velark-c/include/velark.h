/* velark-native for C and every language that can call it. See README.md.
 *
 * Experimental and unaudited, like the engine itself.
 *
 * Rules for all functions:
 * - Those that return int32_t give a negative VELARK_ERROR_* on failure.
 * - Nothing here starts a thread. Calls on the same socket or config must not overlap, so use
 *   each from one thread or behind a lock. Different ones are independent.
 * - Timers only run inside velark_poll, so keep calling it.
 * - Addresses are text with a port: "192.0.2.1:7000" or "[2001:db8::1]:7000". Host names are
 *   not looked up. Port 0 lets the system choose.
 */
#ifndef VELARK_H
#define VELARK_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Raised when something here changes that breaks programs. Compare with velark_abi(). */
#define VELARK_ABI 1

#define VELARK_KEY_BYTES 32
#define VELARK_TOKEN_BYTES 36
#define VELARK_EARLY_BYTES 1000 /* the longest message for velark_connect_early */

/* ---- errors ---- */
#define VELARK_ERROR_ARGUMENT (-1)        /* a null pointer or a value outside its range */
#define VELARK_ERROR_ADDRESS (-2)         /* not an address with a port */
#define VELARK_ERROR_CONFIG (-3)          /* the settings contradict each other */
#define VELARK_ERROR_SYSTEM (-4)          /* the operating system refused */
#define VELARK_ERROR_NOT_CONNECTED (-5)   /* no such session, or not connected yet */
#define VELARK_ERROR_UNKNOWN_CHANNEL (-6)
#define VELARK_ERROR_TOO_LARGE (-7)       /* the message, or the text for your buffer */
#define VELARK_ERROR_FULL (-8)            /* too much is waiting. Poll, then try again */
#define VELARK_ERROR_INTERNAL (-9)        /* a bug in Velark. Free the socket */
/* The rest only comes from velark_kit.h. */
#define VELARK_ERROR_GONE (-10)           /* the room, member, request or stream has ended */
#define VELARK_ERROR_REFUSED (-11)        /* the other side said no, with `code` */
#define VELARK_ERROR_WRONG_ROLE (-12)     /* only a server, or only a client, can do this */
#define VELARK_ERROR_NOT_RUN (-13)        /* the time ran out before the call was started */
#define VELARK_ERROR_UNKNOWN (-14)        /* the call may have run or not. Do not just repeat it */
#define VELARK_ERROR_UNSUPPORTED (-15)    /* the other side has a version that cannot do this */

/* ---- how a channel delivers ---- */
#define VELARK_UNORDERED 1 /* at most once, in any order: events, voice */
#define VELARK_LATEST 2    /* old ones give way to new ones: positions */
#define VELARK_RELIABLE 3  /* every one, once and in order: chat, files */

/* ---- settings of a channel ---- */
#define VELARK_CHANNEL_PRIORITY 1    /* 0 to 255, lower leaves first. 128 */
#define VELARK_CHANNEL_MAX_MESSAGE 2 /* bytes. 65536 */
#define VELARK_CHANNEL_QUEUE_BYTES 3 /* that may wait locally. 262144 */
#define VELARK_CHANNEL_MAX_AGE_MS 4  /* drop unreliable messages after this. 0 means never. 0 */
#define VELARK_CHANNEL_WINDOW 5      /* reliable segments on the way, 1 to 2048. 128 */
#define VELARK_CHANNEL_ORDERED 6     /* 0 lets reliable messages overtake each other. 1 */
#define VELARK_CHANNEL_REPAIR 7      /* 0 turns repair of unreliable messages off. 1 */
#define VELARK_CHANNEL_EARLY 8       /* 1 allows velark_connect_early, on both ends. 0 */
#define VELARK_CHANNEL_PROMPT 9      /* 1 repairs lost unordered messages at once, for input. 0 */

/* ---- settings of a socket ---- */
#define VELARK_MAX_SESSIONS 1           /* 1 to 65535. 1024 */
#define VELARK_MAX_SESSIONS_PER_PEER 2  /* 4 */
#define VELARK_MAX_STRANGERS 3          /* sessions with keys that were not allowed. 0 */
#define VELARK_MAX_STRANGERS_PER_HOST 4 /* 8 */
#define VELARK_SESSION_QUEUE_BYTES 5    /* that may wait in all channels of one session */
#define VELARK_IDLE_TIMEOUT_MS 6        /* 1 to 60000. 15000 */
#define VELARK_KEEPALIVE_MS 7           /* 0 for none, up to 60000. 5000 */
#define VELARK_PADDING 8                /* hide lengths: multiples of this, up to 1200. 0 */

/* ---- what happened ---- */
#define VELARK_EVENT_CONNECTED 1 /* `key` is whose session it is */
#define VELARK_EVENT_MESSAGE 2   /* `channel`, `data` and `len` */
#define VELARK_EVENT_CLOSED 3    /* `reason`, and `code` if the peer closed it */

/* ---- why a session ended ---- */
#define VELARK_CLOSED_LOCAL 1             /* by velark_close */
#define VELARK_CLOSED_PEER 2              /* by the peer, with `code` */
#define VELARK_CLOSED_IDLE 3              /* nothing came for VELARK_IDLE_TIMEOUT_MS */
#define VELARK_CLOSED_HANDSHAKE_TIMEOUT 4 /* nobody there, a wrong key, or not allowed */
#define VELARK_CLOSED_PROTOCOL 5          /* the peer broke the protocol */
#define VELARK_CLOSED_SUPERSEDED 6        /* the same key connected again, or was revoked */

/* ---- numbers about a session ---- */
#define VELARK_STAT_RTT_US 1            /* smoothed round trip. 0 while unknown */
#define VELARK_STAT_MIN_RTT_US 2        /* without waiting in queues. 0 while unknown */
#define VELARK_STAT_RTT_VARIATION_US 3
#define VELARK_STAT_LOSS_PPM 4          /* recent packets lost out of a million */
#define VELARK_STAT_SEND_RATE 5         /* bytes per second that the path takes now */
#define VELARK_STAT_QUEUED_BYTES 6      /* waiting to be sent or acknowledged */
#define VELARK_STAT_PACKETS_SENT 7
#define VELARK_STAT_PACKETS_RECEIVED 8
#define VELARK_STAT_PACKETS_LOST 9
#define VELARK_STAT_MESSAGES_DROPPED 10 /* unreliable ones given up before sending */

typedef struct velark_config velark_config;
typedef struct velark_socket velark_socket;

typedef struct velark_event {
    uint32_t kind; /* VELARK_EVENT_* */
    uint32_t session;
    uint32_t channel;
    uint32_t reason; /* VELARK_CLOSED_* */
    uint32_t code;
    /* Only until the next velark_poll or velark_free on this socket. Never null. */
    const uint8_t *data;
    size_t len;
    uint8_t key[VELARK_KEY_BYTES];
} velark_event;

/* The VELARK_ABI that the library was built with. */
uint32_t velark_abi(void);
/* What an error means, in English. Never null, and never to be freed. */
const char *velark_error_text(int32_t error);

/* ---- keys ---- */

/* Make a new key pair. Keep the secret one to yourself, the other end needs the public one. */
int32_t velark_key_generate(uint8_t secret[VELARK_KEY_BYTES], uint8_t public_key[VELARK_KEY_BYTES]);
/* The public key that belongs to a secret one. */
int32_t velark_key_public(const uint8_t secret[VELARK_KEY_BYTES], uint8_t public_key[VELARK_KEY_BYTES]);

/* ---- settings ---- */

/* Null without a secret key. Free it with velark_config_free once the sockets are open. */
velark_config *velark_config_new(const uint8_t secret[VELARK_KEY_BYTES]);
void velark_config_free(velark_config *config);
/* Add channel `id`, 0 to 255. Both ends need the same channels. */
int32_t velark_config_channel(velark_config *config, uint32_t id, uint32_t mode);
/* Change a VELARK_CHANNEL_* of a channel that was added. */
int32_t velark_config_channel_set(velark_config *config, uint32_t id, uint32_t setting, uint64_t value);
/* Change one of VELARK_MAX_SESSIONS to VELARK_PADDING. */
int32_t velark_config_set(velark_config *config, uint32_t setting, uint64_t value);
/* Let the holder of this key connect. Without any, a server takes nobody. */
int32_t velark_config_allow(velark_config *config, const uint8_t key[VELARK_KEY_BYTES]);

/* ---- sockets ---- */

/* Open a server at `local`. */
int32_t velark_listen(const velark_config *config, const char *local, velark_socket **socket);
/* Start a session with the holder of `key` at `remote`, without waiting for it: poll until
 * VELARK_EVENT_CONNECTED or VELARK_EVENT_CLOSED. A null `local` takes any address and port. */
int32_t velark_connect(const velark_config *config, const char *local, const char *remote,
                       const uint8_t key[VELARK_KEY_BYTES], velark_socket **socket, uint32_t *session);
/* The same, faster for those who were here before. The message travels with the handshake. With a
 * `token` of an earlier session its answer is back after one round trip and not two. Without one
 * (null) the server first checks our address, so nothing is saved yet, but the session gets a
 * token for the next time. Null `data` sends no message.
 *
 * CAREFUL: such a message is protected by the key of the server alone. Whoever steals that key
 * can read it later, and can make up such messages from anybody. Do not put secrets in it. It
 * arrives once at most, like any other. A server that does not allow it gets it as an ordinary
 * message once the session is up. */
int32_t velark_connect_early(const velark_config *config, const char *local, const char *remote,
                             const uint8_t key[VELARK_KEY_BYTES], const uint8_t *token,
                             uint32_t channel, const void *data, size_t len,
                             velark_socket **socket, uint32_t *session);
/* Write a token that makes the next velark_connect_early to this server faster. It works once,
 * from the same IP address, for up to an hour, until the server restarts. Only sessions made by
 * velark_connect_early have one, once connected. Otherwise VELARK_ERROR_NOT_CONNECTED. */
int32_t velark_resume_token(velark_socket *socket, uint32_t session, uint8_t token[VELARK_TOKEN_BYTES]);
/* Close the socket. The peers are not told, so call velark_close first. */
void velark_free(velark_socket *socket);

/* Receive, send what is due, and fill `event` if something happened. 1 if so, 0 if not.
 * Waits up to `wait_ms` for it. With 0 it never waits: call it in every frame until it gives 0. */
int32_t velark_poll(velark_socket *socket, uint32_t wait_ms, velark_event *event);
/* Send a message, at once if the path has room. `data` may be null if `len` is 0. */
int32_t velark_send(velark_socket *socket, uint32_t session, uint32_t channel, const void *data, size_t len);
/* End a session and tell the peer `code`, 0 to 65535. */
int32_t velark_close(velark_socket *socket, uint32_t session, uint32_t code);

/* Let the holder of this key connect from now on. */
int32_t velark_allow(velark_socket *socket, const uint8_t key[VELARK_KEY_BYTES]);
/* End its sessions and let it in no more. */
int32_t velark_revoke(velark_socket *socket, const uint8_t key[VELARK_KEY_BYTES]);
/* Move a client to another local address, for example after the network changed. By itself it
 * does so after a second of silence, unless it was given a port. */
int32_t velark_rebind(velark_socket *socket, const char *local);

/* Write one of VELARK_STAT_* to `value`. */
int32_t velark_stat(velark_socket *socket, uint32_t session, uint32_t stat, uint64_t *value);
/* Write our own address as text that ends in 0. 64 bytes are enough. */
int32_t velark_local_address(velark_socket *socket, char *text, size_t capacity);
/* The same for the peer of a session. */
int32_t velark_peer_address(velark_socket *socket, uint32_t session, char *text, size_t capacity);

#ifdef __cplusplus
}
#endif

#endif
