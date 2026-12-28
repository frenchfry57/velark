/* velark-kit for C and every language that can call it: rooms, shared state, calls, streams and pipes.
 * Only in a library that was built with the feature "kit". See README.md.
 *
 * A node is a server with rooms, or a client of one. It has a thread of its own for the network,
 * so nothing waits for your frames. You take events with velark_node_next.
 *
 * Rules, beside those of velark.h:
 * - Calls on one node must not overlap.
 * - Functions marked "queued" return before it is done. If it then fails, a
 *   VELARK_KIT_FAILED event says so. They happen in the order of the calls.
 * - Functions marked "asks" wait for the thread of the node, usually for much less than a
 *   millisecond, and for a second at most.
 * - Text and data come with their length. Text need not end in 0, except addresses.
 */
#ifndef VELARK_KIT_H
#define VELARK_KIT_H

#include "velark.h"

#ifdef __cplusplus
extern "C" {
#endif

/* ---- settings ---- */
#define VELARK_NODE_SESSIONS 1              /* 1 to 65535. 1024 */
#define VELARK_NODE_SESSIONS_PER_KEY 2      /* 4 */
#define VELARK_NODE_STRANGERS 3             /* sessions with keys that were not allowed. 0 */
#define VELARK_NODE_STRANGERS_PER_ADDRESS 4 /* 8 */
#define VELARK_NODE_IDLE_TIMEOUT_MS 5       /* 1000 to 60000. 15000 */
#define VELARK_NODE_MESSAGE_BYTES 6         /* the largest room message, up to 64000. 64000 */
#define VELARK_NODE_CALLS 7                 /* that one peer may have in flight. 64 */
#define VELARK_NODE_ROOMS 8                 /* of one session. 8 */
#define VELARK_NODE_MEMBERS 9               /* of one room, up to 1024. 256 */
#define VELARK_NODE_STREAMS 10              /* of one client. 8 */
#define VELARK_NODE_INCOMING_STREAMS 11     /* of others that a client keeps. 128 */
#define VELARK_NODE_STATE_KEYS 12           /* of one room. 4096 */
#define VELARK_NODE_STATE_BYTES 13          /* of one room. 1048576 */
#define VELARK_NODE_STATE_RATE 14           /* changes sent per second, 1 to 1000. 20 */
#define VELARK_NODE_RECONNECT_MS 15         /* how long a client dials again, 0 never. 300000 */

/* ---- streams ---- */
#define VELARK_STREAM_VOICE 0 /* up to 2027 bytes, played through a jitter buffer */
#define VELARK_STREAM_VIDEO 1 /* up to 256 KiB less 21 bytes. The newest wins */
#define VELARK_STREAM_DATA 2  /* up to 16 KiB less 21 bytes, handed over at once: positions, input */

#define VELARK_HEAR_OFF 0   /* as at first */
#define VELARK_HEAR_TOO 1   /* the server as well as the members */
#define VELARK_HEAR_ALONE 2 /* the server and nobody else: what clients tell one that decides */

#define VELARK_ROUTE_EVERYONE 0 /* all other members, as at first */
#define VELARK_ROUTE_ONLY 1     /* these members, and nobody if there are none */

#define VELARK_FRAME_KEY 0        /* stands alone */
#define VELARK_FRAME_DELTA 1      /* builds on the key or delta frame before it */
#define VELARK_FRAME_DISPOSABLE 2 /* the same, and nothing builds on it */

/* The member number of the server. */
#define VELARK_SERVER 0

/* ---- what happened, and which fields of velark_kit_event it uses ---- */
#define VELARK_KIT_CONNECTED 1      /* peer, key */
#define VELARK_KIT_DISCONNECTED 2   /* peer, reason, code. `value` is 1 if it dials again */
#define VELARK_KIT_ENDED 3          /* error, reason, code. The last event: free the node */
#define VELARK_KIT_FAILED 4         /* error, and `room` if it was about one */
#define VELARK_KIT_JOIN_REQUEST 5   /* server: request, peer, key, name, data is the ticket */
#define VELARK_KIT_JOINED 6         /* client: request, room, member is what we are */
#define VELARK_KIT_JOIN_FAILED 7    /* client: request, error, code */
#define VELARK_KIT_MESSAGE 8        /* room, member who said it, data */
#define VELARK_KIT_MEMBER_JOINED 9  /* room, member. On a server also peer */
#define VELARK_KIT_MEMBER_LEFT 10   /* the same */
#define VELARK_KIT_REMOVED 11       /* client: room, code. The server put us out */
#define VELARK_KIT_REJOINED 12      /* client: room is the new one, `value` the one it was */
#define VELARK_KIT_REJOIN_FAILED 13 /* client: `value` is the room it was, error, code */
#define VELARK_KIT_STATE 14         /* room, item, data. `value` is 1 if it was removed */
#define VELARK_KIT_RESYNCED 15      /* client: room. Its state is current again */
#define VELARK_KIT_CALL 16          /* request, peer, method, data. Answer or refuse it */
#define VELARK_KIT_ANSWER 17        /* request, data */
#define VELARK_KIT_CALL_FAILED 18   /* request, error, code */
#define VELARK_KIT_STREAM_OPENED 19 /* room, member, stream, stream_kind */
#define VELARK_KIT_STREAM 20        /* the same, number, `value` is captured_us, data */
#define VELARK_KIT_STREAM_CLOSED 21 /* room, member, stream */
#define VELARK_KIT_BITRATE 22       /* our `stream`, `value` in bits per second */
#define VELARK_KIT_KEY_WANTED 23    /* our `stream`. Send a VELARK_FRAME_KEY */
#define VELARK_KIT_QUALITY 24       /* peer, code is 0 good, 1 fair, 2 poor, `value` round trip in us */

/* Pipes. `request` is the pipe. These come after everything else that is there already. */
#define VELARK_KIT_PIPE_OFFERED 25  /* request, peer, data is the label. Accept or stop it */
#define VELARK_KIT_PIPE_DATA 26     /* request, peer, data: the next bytes of it */
#define VELARK_KIT_PIPE_WRITABLE 27 /* request, peer. There is room again */
#define VELARK_KIT_PIPE_ENDED 28    /* request, peer, error, code. See velark_pipe_finish */

/* Straight to another client. */
#define VELARK_KIT_INTRODUCED 29    /* client: request, key of the other, `value` is 1 if the new
                                     * node is the server of the two. Meet it or decline */

/* ---- why a session ended ---- */
#define VELARK_REASON_LOCAL 1     /* by us */
#define VELARK_REASON_REMOTE 2    /* by the other side, with `code` */
#define VELARK_REASON_LOST 3      /* nothing arrived for too long */
#define VELARK_REASON_VERSION 4   /* no version in common */
#define VELARK_REASON_VIOLATION 5 /* one side broke the protocol */
#define VELARK_REASON_SLOW 6      /* more had to be sent than the peer took */
#define VELARK_REASON_REPLACED 7  /* a newer session of the same key */
#define VELARK_REASON_SHUTDOWN 8  /* the server stopped */
#define VELARK_REASON_OTHER 9

typedef struct velark_node_config velark_node_config;
typedef struct velark_node velark_node;

typedef struct velark_kit_event {
    uint32_t kind; /* VELARK_KIT_* */
    int32_t error; /* VELARK_ERROR_* */
    uint64_t room;
    uint64_t peer;
    uint64_t value;
    uint32_t request;
    uint32_t member;
    uint32_t stream;
    uint32_t stream_kind;
    uint32_t number; /* counts up with every frame of a stream */
    uint32_t item;   /* which value of the state */
    uint32_t method;
    uint32_t reason; /* VELARK_REASON_* */
    uint32_t code;
    uint32_t reserved;
    /* Only until the next velark_node_next or velark_node_free on this node. Never null. */
    const uint8_t *data;
    size_t len;
    const uint8_t *name;
    size_t name_len;
    uint8_t key[VELARK_KEY_BYTES];
} velark_kit_event;

/* ---- settings ---- */

/* Null without a secret key. Free it once the nodes are made. */
velark_node_config *velark_node_config_new(const uint8_t secret[VELARK_KEY_BYTES]);
void velark_node_config_free(velark_node_config *config);
/* Change one of VELARK_NODE_*. */
int32_t velark_node_config_set(velark_node_config *config, uint32_t setting, uint64_t value);
/* Let the holder of this key connect to a server. */
int32_t velark_node_config_allow(velark_node_config *config, const uint8_t key[VELARK_KEY_BYTES]);

/* ---- nodes ---- */

/* Open a server at `local`. */
int32_t velark_node_listen(const velark_node_config *config, const char *local, velark_node **node);
/* Start a client of the server at `remote` that holds `key`, without waiting for it:
 * VELARK_KIT_CONNECTED or VELARK_KIT_ENDED follows. Until then nothing else can be done. */
int32_t velark_node_connect(const velark_node_config *config, const char *remote,
                            const uint8_t key[VELARK_KEY_BYTES], velark_node **node);
/* End all sessions, tell the peers, and stop. Takes a second at most. */
void velark_node_free(velark_node *node);
/* Fill `event` if something happened, waiting up to `wait_ms` for it. 1 if so, 0 if not. */
int32_t velark_node_next(velark_node *node, uint32_t wait_ms, velark_kit_event *event);
/* Write our own address as text that ends in 0. 64 bytes are enough. */
int32_t velark_node_local_address(velark_node *node, char *text, size_t capacity);

/* Server, queued: let the holder of this key connect from now on. */
int32_t velark_node_allow(velark_node *node, const uint8_t key[VELARK_KEY_BYTES]);
/* Server, queued: end its sessions with `code`, 0 to 255, and let it in no more. */
int32_t velark_node_revoke(velark_node *node, const uint8_t key[VELARK_KEY_BYTES], uint32_t code);
/* Queued: end the session with a peer and tell it `code`, 0 to 255. */
int32_t velark_node_disconnect(velark_node *node, uint64_t peer, uint32_t code);

/* ---- straight to another client ---- */

/* Server, asks: suggest a direct connection to two of its clients, which both get
 * VELARK_KIT_INTRODUCED. In that connection `host` is the server, and `guest` its client. Fails with
 * VELARK_ERROR_GONE if one has left, VELARK_ERROR_UNSUPPORTED if one is too old for it, and
 * VELARK_ERROR_FULL if one has too much going on. */
int32_t velark_node_introduce(velark_node *node, uint64_t host, uint64_t guest);
/* Client: go along with a VELARK_KIT_INTRODUCED, within half a minute. This tells the other the
 * address of this device. `direct` is a new node for the two alone, with a thread of its own. Take
 * events from it, and free it, like from any other. Its first one is
 * - VELARK_KIT_CONNECTED, usually after a few round trips once the other goes along too, or
 * - VELARK_KIT_ENDED if nothing comes of it, with VELARK_ERROR_REFUSED if the other did not come, and
 *   VELARK_ERROR_NOT_CONNECTED if their routers let nothing through. Carry on through the server.
 * What they send goes past the server, encrypted between the two. The other one is who holds the
 * `key` of the event. A lost direct connection is not dialed again: VELARK_KIT_DISCONNECTED is its
 * last event on both sides. Free it then, and ask the server for a new introduction.
 * `config` gives the settings, and only those. Null takes those of this node. */
int32_t velark_node_meet(velark_node *node, uint32_t request, const velark_node_config *config,
                         velark_node **direct);
/* Client: do not let the other wait. */
int32_t velark_node_decline(velark_node *node, uint32_t request);

/* ---- rooms ---- */

/* Server, asks: the room of this name, which is made if there is none. From now on it stays when its
 * last member leaves, with its state and your streams, until velark_room_close. So its values can be
 * set once, before anybody is there. Clients still ask to join it. */
int32_t velark_node_open_room(velark_node *node, const void *name, size_t name_len, uint64_t *room);
/* Client: ask to join a room by name, of up to 64 bytes, with a ticket of up to 1024 for the
 * server to judge. VELARK_KIT_JOINED or VELARK_KIT_JOIN_FAILED follows with this `request`. */
int32_t velark_node_join(velark_node *node, const void *name, size_t name_len, const void *ticket,
                         size_t ticket_len, uint32_t *request);
/* Server, asks: answer a VELARK_KIT_JOIN_REQUEST. Makes the room if there is none of this name, and
 * such a room ends when its last member leaves. See velark_node_open_room for one that stays. */
int32_t velark_node_admit(velark_node *node, uint32_t request, uint64_t *room, uint32_t *member);
/* Server, queued: keep it out and tell it `code`, 0 to 255. */
int32_t velark_node_turn_away(velark_node *node, uint32_t request, uint32_t code);

/* Queued. From a client to the server only, which decides who hears it. From the server to
 * every member. */
int32_t velark_room_send(velark_node *node, uint64_t room, const void *data, size_t len);
/* Server, queued: to one member. `from` is who it comes from: VELARK_SERVER or a member whose
 * words are passed on. */
int32_t velark_room_send_to(velark_node *node, uint64_t room, uint32_t from, uint32_t to,
                            const void *data, size_t len);
/* Server, queued: pass on what `from` said to everybody else. */
int32_t velark_room_send_to_others(velark_node *node, uint64_t room, uint32_t from,
                                   const void *data, size_t len);
/* Server, queued: put a member out and tell it `code`, 0 to 255. */
int32_t velark_room_kick(velark_node *node, uint64_t room, uint32_t member, uint32_t code);
/* Server, asks: put everybody out, tell them `code`, 0 to 255, and end the room with its state and
 * your streams to it. For any room, also one that nobody made to stay. */
int32_t velark_room_close(velark_node *node, uint64_t room, uint32_t code);
/* Client, asks. No event of the room comes after this. */
int32_t velark_room_leave(velark_node *node, uint64_t room);
/* Asks: who is in the room, ourselves included. Writes up to `capacity` numbers and returns how
 * many there are, which can be more. */
int32_t velark_room_members(velark_node *node, uint64_t room, uint32_t *members, size_t capacity);

/* Server, queued: give an item of the shared state a value of up to 1024 bytes. Every member
 * ends up with the newest, also those who join later. */
int32_t velark_room_set(velark_node *node, uint64_t room, uint32_t item, const void *data, size_t len);
/* Server, queued: the same for these members only. To others it is as if there were no such item,
 * and those who had it see it removed. Every call names all it is for: velark_room_set means
 * everybody again. Who joins later, or again, has a new number and is not among them. */
int32_t velark_room_set_for(velark_node *node, uint64_t room, uint32_t item, const void *data,
                            size_t len, const uint32_t *members, size_t count);
/* Server, queued: take it away. */
int32_t velark_room_remove(velark_node *node, uint64_t room, uint32_t item);

/* ---- calls: questions with an answer ---- */

/* Ask a peer. For a client `peer` is 0, the server. VELARK_KIT_ANSWER or VELARK_KIT_CALL_FAILED
 * follows with this `request`, after `within_ms` at the latest. */
int32_t velark_node_call(velark_node *node, uint64_t peer, uint32_t method, const void *data,
                         size_t len, uint32_t within_ms, uint32_t *request);
/* Queued: answer a VELARK_KIT_CALL. */
int32_t velark_node_answer(velark_node *node, uint32_t request, const void *data, size_t len);
/* Queued: refuse it and tell the caller `code`, 0 to 65535. */
int32_t velark_node_refuse(velark_node *node, uint32_t request, uint32_t code);

/* ---- streams ---- */

/* Asks: start a stream to the members of a room. `stream` is only for this node. On a server
 * members hear it as VELARK_SERVER, and it is for voice and data. */
int32_t velark_room_open_stream(velark_node *node, uint64_t room, uint32_t kind, uint32_t *stream);
/* Server, asks: the same for one member, and nobody else hears of it. Pushing to it fails with
 * VELARK_ERROR_GONE once the member has left. Close it then. */
int32_t velark_room_open_stream_to(velark_node *node, uint64_t room, uint32_t member, uint32_t kind,
                                   uint32_t *stream);
/* Server, asks: get what members send in streams of this kind as VELARK_KIT_STREAM. `hear` is a
 * VELARK_HEAR_*. Off again once the room has ended. */
int32_t velark_room_hear(velark_node *node, uint64_t room, uint32_t kind, uint32_t hear);
/* Server, queued: choose who hears all streams of a member, also those it opens later, for example
 * the players near it. `route` is a VELARK_ROUTE_*, and only one of them looks at the `count`
 * `listeners`. It replaces the route before it and is forgotten when the member leaves. Naming
 * a member that is not there changes nothing. */
int32_t velark_room_route(velark_node *node, uint64_t room, uint32_t member, uint32_t route,
                          const uint32_t *listeners, size_t count);
/* Server, queued: the same for one stream, whatever velark_room_route says of its member. `stream` is
 * that of VELARK_KIT_STREAM_OPENED. For a stream of your own to the whole room, `member` is
 * VELARK_SERVER and `stream` what velark_room_open_stream gave. */
int32_t velark_room_route_stream(velark_node *node, uint64_t room, uint32_t member, uint32_t stream,
                                 uint32_t route, const uint32_t *listeners, size_t count);
/* Send a frame that was captured at `captured_us` of a clock of your own. Never waits. If too
 * much is waiting the frame is dropped, with VELARK_ERROR_FULL. `frame` is a VELARK_FRAME_*, and
 * only counts for video. */
int32_t velark_stream_push(velark_node *node, uint32_t stream, uint64_t captured_us, uint32_t frame,
                           const void *data, size_t len);
int32_t velark_stream_close(velark_node *node, uint32_t stream);

/* ---- pipes: bytes of any number, in order, all of them or an error ---- */

/* Asks: start to send a file or anything else that is large. For a client `peer` is 0, the
 * server. The label of up to 1024 bytes says what it is, and only you give it a meaning. The
 * other side gets VELARK_KIT_PIPE_OFFERED. Everything else goes before pipes on the way. Four to
 * one peer run at once, and up to 60 more wait for their turn. */
int32_t velark_node_open_pipe(velark_node *node, uint64_t peer, const void *label, size_t len,
                              uint32_t *pipe);
/* Take what a VELARK_KIT_PIPE_OFFERED offers. VELARK_KIT_PIPE_DATA follows. The writer is held up
 * while you do not call velark_node_next, so nothing piles up. If the writer takes back an offer
 * before you answer, you get VELARK_KIT_PIPE_ENDED with VELARK_ERROR_GONE. Of one peer 16 offers may
 * wait for your answer, and further ones are refused with code 0. */
int32_t velark_pipe_accept(velark_node *node, uint32_t pipe);
/* Send the next bytes, as many as there is room for, which `taken` says. Never waits. If it is
 * less than `len`, go on with the rest at the next VELARK_KIT_PIPE_WRITABLE. */
int32_t velark_pipe_write(velark_node *node, uint32_t pipe, const void *data, size_t len,
                          size_t *taken);
/* That was all. VELARK_KIT_PIPE_ENDED follows once the other side took the last byte out of its
 * node, so wait for it before velark_node_free. Its `error` is
 * - 0 if nothing is missing. The reader gets the same,
 * - VELARK_ERROR_REFUSED if the reader stopped it, with its `code`,
 * - VELARK_ERROR_GONE if the writer stopped it,
 * - VELARK_ERROR_NOT_CONNECTED if the session ended. What came is not all of it.
 * Without velark_pipe_finish it comes only with an error. */
int32_t velark_pipe_finish(velark_node *node, uint32_t pipe);
/* Refuse an offer, or stop reading or writing. The other side gets VELARK_KIT_PIPE_ENDED, a writer
 * with `code`, 0 to 65535. We get nothing more of this pipe. */
int32_t velark_pipe_stop(velark_node *node, uint32_t pipe, uint32_t code);

#ifdef __cplusplus
}
#endif

#endif
