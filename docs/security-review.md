# Security review of our own code

**This is not an independent audit.** The project's own AI tools reviewed code that was largely written with the same kind of tools, so both can share the same blind spots. The audit that [SECURITY.md](../SECURITY.md) asks for is still missing. Until there is one, keep Velark off sensitive production paths.

This file holds only what may be public. Whatever can be exploited goes to the maintainer in private first, so its absence here proves nothing.

## What was looked at

The review of December 2026 covered `velark-native`, `velark-sys`, `velark-kit`, `velark-direct`, `velark-portmap` and `velark-c`. It took the place of somebody on the network path, of somebody who only sends packets with false addresses, of a member who holds a valid key, and of somebody in the same local network. The QUIC library in the root of the repository was not part of it, and neither were `quinn`, `rustls`, `ring` and `tokio`.

"Read" means that the code was read with one question in mind. "Tested" means that a test in this repository checks it.

| Question | How | Result |
| --- | --- | --- |
| Is the handshake Noise IK as specified? | Read. Tested with a published handshake, byte for byte | Yes, with the transcript and the keys that follow |
| Weak public keys | Tested with 31 Wycheproof cases whose result is zero | All refused |
| Replay and downgrade of the first message | Read. Tested in `tests/early.rs` and `tests/hostile.rs` | An early message is tied to a cookie or token, and that works once. The type and version of the packet are part of what is authenticated |
| Can a nonce repeat after a change of keys, a move or a failure? | Read. The fuzzer of the engine covers moves and changes of keys | No case found. The counter is used up before the packet is sealed, and it never goes back |
| What a failed decryption leaves | Tested | Zeros in records. The handshake leaves its output empty |
| Secrets and time | Read | No branch and no table depends on a key, also in AES without processor support. Not measured |
| Replies before an address is proved | Read. Tested in `tests/hostile.rs` | At most 94 bytes for a request of 1200 |
| Acknowledgements of packets that were never sent | Read. The fuzzer sends them | The session ends |
| Copied packets from a new address | Tested in `tests/migration.rs` | The address must return a token first |
| Unsafe code in `velark-sys` and `velark-c` | Read, each block with its reason | No fault found. Panics stop at the C boundary. The rules for pointers and threads in the headers are for the caller to keep |
| Extreme numbers from a member | Read. Tested by the fuzzers and for capture times in `jitter.rs` | One panic, see below |
| What a member may do in rooms, state, calls, streams and pipes | Read. The fuzzer of the kit sends messages of all these kinds | No way found to act for somebody else |
| False addresses in an introduction | Read | The other side sends small checks to a private address of the peer's choice, for 2.4 seconds at most. Loopback, multicast and broadcast are left out |
| Lies in the local network about the router | Read | They can prevent a forward or give a wrong address. The address is only where to try, and the keys decide who is there |
| The wrappers of `velark-c` for C# and Python | Read | No fault found. They check the length of keys and tokens, and copy what the library lends them |

## What was found and fixed

All three took an established session, so a key that the other side admits, or a server that lets strangers in. Nothing had been released with any of them.

* **Lone fragments cost much processor time.** When the first fragment of a message arrives on an unreliable channel, the receiver has to set aside and clear room for all of it. Tiny fragments of ever new messages, of different sizes, cost far more processor time than their traffic should: on a channel for 256 KB about 34 Mbit/s were enough to keep one core of an x86 server busy. In the kit that slowed down all sessions of a node. Memory stayed within its limits, and no keys or content were exposed. Now arrived bytes have to pay for room, see the limits in the [protocol](../crates/velark-native/docs/protocol.md).
* **A false count of bytes stopped a node.** A peer that claimed to have seen more of a pipe than it was sent made a subtraction overflow, which panics in builds that check for it, as debug builds do. The kit had stored the count before it checked it. This review had read that code and missed it. Longer fuzzing of the kit found it. Afterwards `velark-kit` and `velark-native` were searched for the same pattern. No second case was found.
* **A peer could change keys with every packet.** Each change makes the receiver derive new keys, which took about 5.8 µs on an x86 server, for a packet of 25 bytes. By calculation about 170,000 such packets a second would keep one core busy. Now a peer gets 64 changes in a row and one more for each 10 ms. An honest one needs one for 2^20 packets or 120 seconds. The search for late packets to acknowledge, which grew with the numbers that a peer left out, now begins where the replay window does.

## What was added

No published vectors existed for several of our own primitives in the edge cases where such code usually fails. The tests now have them:

| Primitive | Source |
| --- | --- |
| Noise IK, both messages and four that follow | `cacophony`, from the tests of `snow` |
| X25519 | Wycheproof |
| ChaCha20-Poly1305 | Wycheproof |
| AES-256-GCM, with and without processor support | Wycheproof |
| HMAC-SHA-256 | Wycheproof |
| HKDF-SHA-256, the second step | RFC 5869, appendix A |
| SHA-256 of a million letters | FIPS 180-2, as in RFC 6234 |
| BLAKE2s | The vectors of its authors |

The files hold a selection. During the review all cases that fit our interfaces ran once: 518 for X25519, 316 for ChaCha20-Poly1305, 66 for AES-256-GCM, 81 for HMAC and 256 for BLAKE2s. All passed. Our functions take only keys of 32 bytes, nonces of 12 and tags of 16, or 32 for HMAC, so the other cases do not apply.

These vectors found no fault. A comment that claimed the self test of RFC 7693 for another test was wrong and is gone.

## What remains risky

* Nobody independent has looked at any of this. That is the largest risk.
* All cryptography is our own code. Vectors show that results are right, not that no secret leaks through time, power or caches. The sums over small messages in `shield.rs` use tables that are looked up by content. Another program on the same processor might learn something about that content, but not about keys.
* Secrets are overwritten after use, but copies that the compiler makes on the stack and in registers are not. Neither is the buffer that `stored_identity` reads a key file with, nor the fixed part of the nonce of a direction.
* Somebody on the path can always stop a session. They can also make a client that is dialing compute more than usual with false replies.
* An admitted peer costs processor time. Admit only keys that you know, keep `Limits` low, and remove who misbehaves. A server that lets strangers in has no such protection.
* Several members together can fill the incoming streams of another one, and a viewer can ask for a key frame twice a second.
* Fuzzing is random and not guided by coverage. After the search described above, both fuzzers ran for five hours in all on GitHub's machines, with checks for overflow: 180,952 seeds for `velark-native` and 255,786 for `velark-kit`, without a fault. That was before the change to reassembly. There is no formal analysis.

## Before a real audit

The [protocol](../crates/velark-native/docs/protocol.md) has the threat model and the limits. An auditor should begin with `noise.rs` and `handshake.rs`, then `crypto.rs`, `endpoint.rs` and the unsafe code in `velark-sys`.
