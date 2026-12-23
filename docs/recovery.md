# Reconnecting without replaying old input

`recovery` replaces a lost connection with a new authenticated one. Nothing carries over automatically. Sequence numbers restart, queued packets are discarded, old readers fail, and commands with an unknown outcome are left to the application.

## Exchange

Both peers agree on one control channel for snapshots, separate from application channels. The frames are ordinary v1 control records, so the datagram and stream formats are unchanged. Both peers must implement this exchange.

1. The client completes mutual TLS with its pinned server and opens a stream holding exactly one record, its snapshot.
2. The host reads that record and closes any older session with the same client certificate.
3. The host answers with exactly one record on its first stream. It may send application traffic afterwards.
4. The client applies the reply, then resumes input.

An empty record is a valid snapshot. The reply also proves that the server accepted the client, which a finished client handshake does not.

## Client

Build a `Supervisor` from `Client::bind_pinned`. Unpinned clients are refused. Call `establish` for the first connection and for each replacement. Wait on `Session::closed`, then check `is_transient` before reconnecting. You can call `establish` earlier, for example after a network change. That closes the current session first.

| Outcome | Behavior |
| --- | --- |
| Timeout, reset, refusal at capacity, host shutdown | Retry after a jittered exponential delay |
| Certificate, server name, pin or protocol failure | Stop with `Rejected` |
| Client refused, or replaced by a newer session | Stop with `Rejected` |
| Attempts or total time used up | Stop with `Exhausted` or `Deadline` |

Trust settings never change between attempts. Attempts are charged before they start. They return only after a session has lasted `stable_after`, measured until the next `establish` call, or after an explicit `reset`. Dropping the future cancels the attempt.

## Host

Share one `Host` across connections from the `Listener`. Run `Host::accept` in its own task with a deadline. Look up the application account from `Returning::peer`, validate `Returning::state`, then call `resume` or `reject`.

One certificate means one live session. Devices sharing an identity displace each other, and the displaced client does not retry. After certificate rotation the old and new leaves count as different peers, so close the old session yourself.

## Commands in doubt

A command may have been applied even though its acknowledgement was lost. Number commands, keep the last applied number with the authoritative state, and include it in the host snapshot. Send only later commands. The [reconnect example](../examples/reconnect.rs) shows this.

Data buffered by a locally closed session is discarded instead of delivered. A task may still hold a record it read just before the close. Lock the application state, check `Session::fence`, then apply the record. Build the host snapshot under the same lock.

## Limits

- Detection of a silent path relies on the 15 second idle timeout. Send application heartbeats and call `establish` sooner if that is too slow.
- An attacker on the network path can still block connections. One able to tamper with the handshake may cause a `Rejected` result. Recovery then stops instead of weakening its checks.
- The host keeps no state across its own restart. Persist command numbers if commands must survive one.
- Dropping a `Session` closes it and abandons unacknowledged data.
- Recovery has been tested on loopback, including a relay that drops all traffic. It has not been tested on mobile handover or real networks.
