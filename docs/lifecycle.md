# Peer revocation and shutdown

## Revocable endpoints

`Client::bind_pinned` and `Listener::bind_pinned` take a list that stays fixed. Use `bind_revocable` to change the list while the endpoint runs. It applies the same TLS validation and exact DER matching, and an empty list still denies everyone.

| Call | Effect |
| --- | --- |
| `allow(leaf)` | Add one leaf for later handshakes |
| `revoke(&leaf)` | Remove the leaf and close its sessions |
| `set_peers(list)` | Replace the list and close sessions it omits |
| `tracked_sessions()` | Count the open sessions held for revocation |

`revoke` and `set_peers` return the number of sessions closed. All three changes return an error on other endpoints, so check the result. A later `allow` or `set_peers` that includes a revoked leaf authorizes it again.

A `PeerAllowlist` is a value. Clones do not share updates. Each revocable endpoint owns its copy, so revoke a leaf on every endpoint that lists it.

The list and the session registry share one lock. A handshake that completes during a revocation is either registered first, and then closed, or checked against the new list. Once `revoke` returns, `accept` or `connect` yields no open session for that leaf. A call already in progress can still return a session that was admitted just before, but it is closed.

If that lock is poisoned, new sessions and `allow` fail. `revoke`, `set_peers` and `shutdown` still remove access.

## Close your sessions

A revocable endpoint needs a handle to each session in order to close it. Dropping your handles therefore **does not close the session**, unlike on other endpoints. Call `close` when you are done, including when the application turns a peer away after the handshake.

A session left open this way keeps its capacity slot until the peer closes it, the 15 second idle timeout fires, it is revoked, or the endpoint shuts down. A peer that keeps sending can hold it open. Closed sessions leave the registry promptly. Dropping the `Client` or `Listener` releases every held handle.

A listener tracks no more sessions than its connection limit. A revocable client tracks up to 256, adjustable with `with_tracked_limit`. A connection beyond that is rejected.

## What revocation cannot do

It cannot recall data already delivered. Datagrams and streams that reached this host before the close can still be read from the closed session. Stop processing a peer once `close_reason` is set. Actions the application already took stand. Data still waiting to be sent to the peer may be discarded.

A client can finish its local handshake and get a session before it learns that the server rejected it. Wait for an application acknowledgment before reporting a login.

## Shutdown

`shutdown(deadline)` on a `Client` or `Listener` refuses new work, closes every session and waits for the transport to drain. It returns `true` when drained and `false` when the deadline arrived first. The close has been requested in both cases, and calling again resumes the wait. Pending and later `accept` and `connect` calls fail with the `ShutDown` error. Test for it with `error.is::<ShutDown>()`.

Draining follows QUIC timers and can take several seconds after a handshake that never got a reply. Waiting for the drain gives the close packets time to leave before the process exits. It does not confirm that the peer received them, or that earlier data arrived. Finish application exchanges before calling it.

## Close codes

| Constant | Code | Meaning |
| --- | --- | --- |
| `CLOSE_REJECTED` | 1 | The handshake completed but the session was not admitted |
| `CLOSE_REVOKED` | 5 | The leaf was removed from a revocable endpoint |
| `CLOSE_SHUTDOWN` | 6 | The endpoint shut down |

Codes 2 through 4 belong to [reconnecting](recovery.md). A `Supervisor` does not retry after `CLOSE_REJECTED` or `CLOSE_REVOKED`. It does retry after `CLOSE_SHUTDOWN`, since the server may be restarting.

`close_kind` maps a `quinn::ConnectionError` to `Rejected`, `Revoked`, `ShutDown` or `Other`. It reads the code the peer sent, so the side that closed sees `Other`. The result is also `Other` when the close packet is lost, or when the close interrupts a handshake and QUIC withholds the application code. Use it for messages and retry policy, never to grant access. A peer chooses its own codes.
