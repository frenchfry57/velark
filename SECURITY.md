# Security status

Velark is an experimental transport. No independent audit has been completed. Keep it off sensitive production paths. A [review by our own AI tools](docs/security-review.md) exists, which does not replace one.

## Trust model

Use Client and Listener with separate local identities and private trust anchors for each role. The TLS provider here uses ring without post-quantum key exchange. The endpoints require TLS 1.3, ALPN velark/1 and a peer certificate. They disable resumption and early data. A client may finish its local handshake before it learns that the server rejected it. Wait for an application acknowledgment before reporting a successful login.

With ordinary `bind`, every client certificate accepted by the supplied trust store can reach the application. Prefer `bind_pinned` for known peers. Bind privileges to the authenticated session. Never grant remote keyboard control, media capture or screen access solely from a channel number or source address.

## Operational limits

Keep private keys outside the repository, restrict file permissions and rotate identities. Replace the trust store and close affected sessions when revoking access. There is no automatic revocation service. Keep clocks accurate.

Address validation, pre-accept limits and bounded datagrams reduce some exposure. They do not prevent flooding. Bound concurrent connections, handshake tasks, application work and total memory across peers. Rate limit authenticated peers too. Treat payloads as hostile, especially at codec and input boundaries.

Report suspected vulnerabilities privately to the maintainer. Avoid public issues containing credentials, personal data or exploitable details.

## Provisioning peers

1. Provision separate server and client trust roots through an authenticated deployment channel. Use narrow application-specific roots. A generic system root bundle is too broad for a client allowlist.
2. Load the leaf certificate first, followed by any intermediate certificates. Supply the matching private key as a rustls PrivateKeyDer. Match the server DNS name against its certificate even when connecting by IP.
3. Start a connection, verify its peer leaf against your policy, then grant specific channel and control permissions. The test identities in the examples are generated in memory for localhost only.
4. To rotate trust, distribute replacement anchors before the switch, deploy fresh identities, retire old endpoints and close old sessions. Test that removed identities are rejected.

Git ignore rules only cover common filenames. They do not protect previously tracked files, terminal output, crash dumps, or files added forcibly. Keep secrets outside the working tree.

## Endpoint allowlists

Use `Client::bind_pinned` and `Listener::bind_pinned` with a separate `PeerAllowlist` for each role. The list matches the exact DER encoding of the end certificate after TLS verification. An empty list denies all sessions. A certificate renewal changes those bytes even if the public key stays the same. Include both leaves during a planned rotation and retire the old endpoint afterwards.

The allowlist gates local access to a completed connection. TLS handshake traffic, including a client certificate, may already have reached the remote endpoint. Use narrow trust roots and the expected server name. Never enroll a leaf learned from an unverified connection. An allowed identity still needs application permissions.

## Listener capacity

The reference listener now defaults to **256** concurrent QUIC connections per endpoint. This changes behavior for busy servers. Set `with_connection_limit` before sharing the listener. Choose a nonzero ceiling from the host memory and CPU budget. Validated arrivals at capacity receive a refusal. Handle the local `AtCapacity` error and continue serving existing peers.

Concurrent accepts share a single admission check. Handshakes and draining connections count until Quinn removes them. The ceiling applies across all IPs on that listener. Use `accept_until` to include waiting and retries in a deadline. Pre-validation traffic, request rates and application task queues need separate limits.

## Inbound datagram budgets

Use `Receiver::guarded` with a per-peer channel map and `Ingress` limits to charge incoming traffic before parsing. Packet and byte bursts are independent. A byte burst smaller than a frame permanently excludes that frame size. Include the six-byte header in the allowance. Each rejected packet yields `None`, with a saturating count exposed by `rate_drops`. Bound how many events a task processes before yielding.

This gate follows QUIC authentication. It limits application decoding work. It cannot prevent congestion on the access link or replace network-side admission controls. The ordinary receive APIs remain available without rate limits.

## Reconnection

`recovery::Supervisor` requires a pinned client and repeats the full mutual TLS and allowlist checks for every connection. It stops on identity or authorization failures and never relaxes trust. Attempts, delays and total time are bounded. `recovery::Host` closes an older session only after the same certificate completes a new handshake and sends a valid snapshot.

After a local close, receivers discard datagrams and control records that Quinn had already buffered. Earlier versions could still return them. Application tasks must check the session fence under their state lock. Read the [recovery limits](docs/recovery.md#limits).
