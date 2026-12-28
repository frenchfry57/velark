//! `velark-kit` for other languages. `include/velark_kit.h` says how to use it.
mod constants;
mod node;
#[cfg(test)]
mod tests;

pub use constants::*;
pub use node::{Node, NodeConfig};

use crate::{
    Outcome, address, byte, bytes, change, constants::*, done, free, guard, put_text, read, small,
    write,
};
use std::{
    ffi::{c_char, c_void},
    panic::{AssertUnwindSafe, catch_unwind},
    time::Duration,
};
use velark_kit::{Identity, Limits, PublicKey};

/// `velark_kit_event`
#[repr(C)]
#[derive(Clone, Copy)]
pub struct RawKitEvent {
    pub kind: u32,
    pub error: i32,
    pub room: u64,
    pub peer: u64,
    pub value: u64,
    pub request: u32,
    pub member: u32,
    pub stream: u32,
    pub stream_kind: u32,
    pub number: u32,
    pub item: u32,
    pub method: u32,
    pub reason: u32,
    pub code: u32,
    pub reserved: u32,
    pub data: *const u8,
    pub len: usize,
    pub name: *const u8,
    pub name_len: usize,
    pub key: [u8; 32],
}
impl RawKitEvent {
    fn new(kind: u32) -> Self {
        Self {
            kind,
            error: 0,
            room: 0,
            peer: 0,
            value: 0,
            request: 0,
            member: 0,
            stream: 0,
            stream_kind: 0,
            number: 0,
            item: 0,
            method: 0,
            reason: 0,
            code: 0,
            reserved: 0,
            data: b"".as_ptr(),
            len: 0,
            name: b"".as_ptr(),
            name_len: 0,
            key: [0; 32],
        }
    }
}

// ---- settings ----

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_config_new(secret: *const [u8; 32]) -> *mut NodeConfig {
    let made = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: the caller gives 32 bytes.
        let secret = unsafe { read(secret) }.ok()?;
        Some(Box::into_raw(Box::new(NodeConfig {
            identity: Identity::from_private(*secret),
            allowed: vec![],
            limits: Limits::default(),
        })))
    }));
    made.ok().flatten().unwrap_or(std::ptr::null_mut())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_config_free(config: *mut NodeConfig) {
    // SAFETY: it came from `velark_node_config_new`, and the caller frees it once.
    unsafe { free(config) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_config_set(
    config: *mut NodeConfig,
    setting: u32,
    value: u64,
) -> i32 {
    done(|| {
        // SAFETY: the caller gives a config that no other call uses.
        let l = &mut unsafe { change(config) }?.limits;
        let within = |least: u64, most: u64| match (least..=most).contains(&value) {
            true => Ok(value),
            false => Err(VELARK_ERROR_ARGUMENT),
        };
        match setting {
            VELARK_NODE_SESSIONS => l.sessions = small(within(1, 65_535)?)?,
            VELARK_NODE_SESSIONS_PER_KEY => l.sessions_per_key = small(value)?,
            VELARK_NODE_STRANGERS => l.strangers = small(value)?,
            VELARK_NODE_STRANGERS_PER_ADDRESS => l.strangers_per_address = small(value)?,
            VELARK_NODE_IDLE_TIMEOUT_MS => {
                l.idle_timeout = Duration::from_millis(within(1000, 60_000)?);
            }
            VELARK_NODE_MESSAGE_BYTES => l.message = small(within(1, 64_000)?)?,
            VELARK_NODE_CALLS => l.calls = small(value)?,
            VELARK_NODE_ROOMS => l.rooms = small(value)?,
            VELARK_NODE_MEMBERS => l.members = small(within(1, 1024)?)?,
            VELARK_NODE_STREAMS => l.streams = small(value)?,
            VELARK_NODE_INCOMING_STREAMS => l.incoming_streams = small(within(1, 65_535)?)?,
            VELARK_NODE_STATE_KEYS => l.state_keys = small(value)?,
            VELARK_NODE_STATE_BYTES => l.state_bytes = small(value)?,
            VELARK_NODE_STATE_RATE => l.state_rate = small(within(1, 1000)?)?,
            VELARK_NODE_RECONNECT_MS => {
                l.reconnect = Duration::from_millis(small::<u32>(value)?.into());
            }
            _ => return Err(VELARK_ERROR_ARGUMENT),
        }
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_config_allow(
    config: *mut NodeConfig,
    key: *const PublicKey,
) -> i32 {
    done(|| {
        // SAFETY: the caller gives a config that no other call uses, and 32 bytes.
        let (config, key) = unsafe { (change(config)?, read(key)?) };
        config.allowed.push(*key);
        Ok(())
    })
}

// ---- nodes ----

/// # Safety
/// `into` is null or has room for a pointer.
unsafe fn give(into: *mut *mut Node, open: impl FnOnce() -> Outcome<Node>) -> i32 {
    done(|| {
        if into.is_null() {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        let node = Box::into_raw(Box::new(open()?));
        // SAFETY: as the caller promises.
        unsafe { write(into, node) }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_listen(
    config: *const NodeConfig,
    local: *const c_char,
    node: *mut *mut Node,
) -> i32 {
    // SAFETY: the caller gives a config that nobody changes meanwhile, a string, and room for a
    // pointer.
    unsafe {
        give(node, || {
            Node::listen(address(local)?, read(config)?.clone())
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_connect(
    config: *const NodeConfig,
    remote: *const c_char,
    key: *const PublicKey,
    node: *mut *mut Node,
) -> i32 {
    // SAFETY: the caller gives a config that nobody changes meanwhile, a string, 32 bytes, and
    // room for a pointer.
    unsafe {
        give(node, || {
            Node::connect(address(remote)?, *read(key)?, read(config)?.clone())
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_introduce(node: *mut Node, host: u64, guest: u64) -> i32 {
    // SAFETY: the caller gives a node that no other call uses.
    done(|| unsafe { change(node) }?.introduce(host, guest))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_meet(
    node: *mut Node,
    request: u32,
    config: *const NodeConfig,
    direct: *mut *mut Node,
) -> i32 {
    // SAFETY: the caller gives a node that no other call uses, null or a config that nobody
    // changes meanwhile, and room for a pointer.
    unsafe {
        give(direct, || {
            change(node)?.meet(request, config.as_ref().map(|c| c.limits))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_decline(node: *mut Node, request: u32) -> i32 {
    // SAFETY: the caller gives a node that no other call uses.
    done(|| unsafe { change(node) }?.decline(request))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_free(node: *mut Node) {
    if !node.is_null() {
        // SAFETY: it came from `give`, and the caller frees it once.
        let node = unsafe { Box::from_raw(node) };
        let _ = catch_unwind(AssertUnwindSafe(|| node.close()));
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_next(
    node: *mut Node,
    wait_ms: u32,
    event: *mut RawKitEvent,
) -> i32 {
    guard(|| {
        if event.is_null() {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        // SAFETY: the caller gives a node that no other call uses.
        let node = unsafe { change(node) }?;
        let Some(next) = node.next(Duration::from_millis(wait_ms.into())) else {
            return Ok(0);
        };
        // SAFETY: the caller gives room for an event.
        unsafe { write(event, next) }?;
        Ok(1)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_local_address(
    node: *mut Node,
    text: *mut c_char,
    capacity: usize,
) -> i32 {
    done(|| {
        // SAFETY: the caller gives a node that no other call uses, and `capacity` bytes.
        unsafe {
            let at = change(node)?.local_address()?;
            put_text(&at.to_string(), text, capacity)
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_allow(node: *mut Node, key: *const PublicKey) -> i32 {
    // SAFETY: the caller gives a node that no other call uses, and 32 bytes.
    done(|| unsafe { change(node)?.allow(*read(key)?) })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_revoke(
    node: *mut Node,
    key: *const PublicKey,
    code: u32,
) -> i32 {
    // SAFETY: the caller gives a node that no other call uses, and 32 bytes.
    done(|| unsafe { change(node)?.revoke(*read(key)?, byte(code)?) })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_disconnect(node: *mut Node, peer: u64, code: u32) -> i32 {
    // SAFETY: the caller gives a node that no other call uses.
    done(|| unsafe { change(node) }?.disconnect(peer, byte(code)?))
}

// ---- rooms ----

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_open_room(
    node: *mut Node,
    name: *const c_void,
    name_len: usize,
    room: *mut u64,
) -> i32 {
    done(|| {
        if room.is_null() {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        // SAFETY: the caller gives a node that no other call uses, `name_len` bytes, and room
        // for a number.
        unsafe { write(room, change(node)?.open_room(bytes(name, name_len)?)?) }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_join(
    node: *mut Node,
    name: *const c_void,
    name_len: usize,
    ticket: *const c_void,
    ticket_len: usize,
    request: *mut u32,
) -> i32 {
    done(|| {
        if request.is_null() {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        // SAFETY: the caller gives a node that no other call uses, as many bytes as it says, and
        // room for a number.
        unsafe {
            let (name, ticket) = (bytes(name, name_len)?, bytes(ticket, ticket_len)?);
            write(request, change(node)?.join(name, ticket)?)
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_admit(
    node: *mut Node,
    request: u32,
    room: *mut u64,
    member: *mut u32,
) -> i32 {
    done(|| {
        if room.is_null() || member.is_null() {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        // SAFETY: the caller gives a node that no other call uses, and room for two numbers.
        unsafe {
            let (at, who) = change(node)?.admit(request)?;
            write(room, at)?;
            write(member, who)
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_turn_away(node: *mut Node, request: u32, code: u32) -> i32 {
    // SAFETY: the caller gives a node that no other call uses.
    done(|| unsafe { change(node) }?.turn_away(request, byte(code)?))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_room_send(
    node: *mut Node,
    room: u64,
    data: *const c_void,
    len: usize,
) -> i32 {
    // SAFETY: the caller gives a node that no other call uses, and `len` bytes.
    done(|| unsafe { change(node)?.send(room, bytes(data, len)?) })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_room_send_to(
    node: *mut Node,
    room: u64,
    from: u32,
    to: u32,
    data: *const c_void,
    len: usize,
) -> i32 {
    // SAFETY: the caller gives a node that no other call uses, and `len` bytes.
    done(|| unsafe { change(node)?.send_to(room, from, to, bytes(data, len)?) })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_room_send_to_others(
    node: *mut Node,
    room: u64,
    from: u32,
    data: *const c_void,
    len: usize,
) -> i32 {
    // SAFETY: the caller gives a node that no other call uses, and `len` bytes.
    done(|| unsafe { change(node)?.send_to_others(room, from, bytes(data, len)?) })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_room_kick(
    node: *mut Node,
    room: u64,
    member: u32,
    code: u32,
) -> i32 {
    // SAFETY: the caller gives a node that no other call uses.
    done(|| unsafe { change(node) }?.kick(room, member, byte(code)?))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_room_close(node: *mut Node, room: u64, code: u32) -> i32 {
    // SAFETY: the caller gives a node that no other call uses.
    done(|| unsafe { change(node) }?.close_room(room, byte(code)?))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_room_leave(node: *mut Node, room: u64) -> i32 {
    // SAFETY: the caller gives a node that no other call uses.
    done(|| unsafe { change(node) }?.leave(room))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_room_members(
    node: *mut Node,
    room: u64,
    members: *mut u32,
    capacity: usize,
) -> i32 {
    guard(|| {
        if members.is_null() && capacity > 0 {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        // SAFETY: the caller gives a node that no other call uses.
        let all = unsafe { change(node) }?.members(room)?;
        for (i, member) in all.iter().take(capacity).enumerate() {
            // SAFETY: the caller gives room for `capacity` numbers.
            unsafe { write(members.add(i), member.get()) }?;
        }
        small(all.len() as u64)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_room_set(
    node: *mut Node,
    room: u64,
    item: u32,
    data: *const c_void,
    len: usize,
) -> i32 {
    // SAFETY: the caller gives a node that no other call uses, and `len` bytes.
    done(|| unsafe { change(node)?.set(room, item, Some(bytes(data, len)?)) })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_room_set_for(
    node: *mut Node,
    room: u64,
    item: u32,
    data: *const c_void,
    len: usize,
    members: *const u32,
    count: usize,
) -> i32 {
    done(|| {
        let size = count.checked_mul(4).ok_or(VELARK_ERROR_TOO_LARGE)?;
        // SAFETY: the caller gives a node that no other call uses, `len` bytes and `count`
        // numbers.
        let (node, value, members) = unsafe {
            (
                change(node)?,
                bytes(data, len)?,
                bytes(members.cast(), size)?,
            )
        };
        let (members, _) = members.as_chunks();
        node.set_for(
            room,
            item,
            value,
            members.iter().map(|m| u32::from_ne_bytes(*m)),
        )
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_room_remove(node: *mut Node, room: u64, item: u32) -> i32 {
    // SAFETY: the caller gives a node that no other call uses.
    done(|| unsafe { change(node) }?.set(room, item, None))
}

// ---- calls ----

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_call(
    node: *mut Node,
    peer: u64,
    method: u32,
    data: *const c_void,
    len: usize,
    within_ms: u32,
    request: *mut u32,
) -> i32 {
    done(|| {
        if request.is_null() {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        let (method, within) = (
            small(method.into())?,
            Duration::from_millis(within_ms.into()),
        );
        // SAFETY: the caller gives a node that no other call uses, `len` bytes, and room for a
        // number.
        unsafe {
            let asked = change(node)?.call(peer, method, bytes(data, len)?, within)?;
            write(request, asked)
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_answer(
    node: *mut Node,
    request: u32,
    data: *const c_void,
    len: usize,
) -> i32 {
    // SAFETY: the caller gives a node that no other call uses, and `len` bytes.
    done(|| unsafe { change(node)?.answer(request, Ok(bytes(data, len)?)) })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_refuse(node: *mut Node, request: u32, code: u32) -> i32 {
    // SAFETY: the caller gives a node that no other call uses.
    done(|| unsafe { change(node) }?.answer(request, Err(small(code.into())?)))
}

// ---- streams ----

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_room_open_stream(
    node: *mut Node,
    room: u64,
    kind: u32,
    stream: *mut u32,
) -> i32 {
    done(|| {
        if stream.is_null() {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        // SAFETY: the caller gives a node that no other call uses, and room for a number.
        unsafe { write(stream, change(node)?.open_stream(room, None, kind)?) }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_room_open_stream_to(
    node: *mut Node,
    room: u64,
    member: u32,
    kind: u32,
    stream: *mut u32,
) -> i32 {
    done(|| {
        if stream.is_null() {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        // SAFETY: the caller gives a node that no other call uses, and room for a number.
        unsafe { write(stream, change(node)?.open_stream(room, Some(member), kind)?) }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_room_hear(node: *mut Node, room: u64, kind: u32, hear: u32) -> i32 {
    // SAFETY: the caller gives a node that no other call uses.
    done(|| unsafe { change(node) }?.hear(room, kind, hear))
}

/// # Safety
/// `listeners` is null or points to `count` members that nobody changes for `'a`.
unsafe fn members<'a>(listeners: *const u32, count: usize) -> Outcome<&'a [u32]> {
    let len = count.checked_mul(4).ok_or(VELARK_ERROR_TOO_LARGE)?;
    // SAFETY: as the caller promises.
    let all = unsafe { bytes(listeners.cast(), len)? };
    // SAFETY: any four bytes are a number.
    match unsafe { all.align_to() } {
        ([], members, []) => Ok(members),
        _ => Err(VELARK_ERROR_ARGUMENT),
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_room_route(
    node: *mut Node,
    room: u64,
    member: u32,
    route: u32,
    listeners: *const u32,
    count: usize,
) -> i32 {
    // SAFETY: the caller gives a node that no other call uses, and `count` members.
    done(|| unsafe { change(node)?.route(room, member, None, route, members(listeners, count)?) })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_room_route_stream(
    node: *mut Node,
    room: u64,
    member: u32,
    stream: u32,
    route: u32,
    listeners: *const u32,
    count: usize,
) -> i32 {
    // SAFETY: the caller gives a node that no other call uses, and `count` members.
    done(|| unsafe {
        let listeners = members(listeners, count)?;
        change(node)?.route(room, member, Some(stream), route, listeners)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_stream_push(
    node: *mut Node,
    stream: u32,
    captured_us: u64,
    frame: u32,
    data: *const c_void,
    len: usize,
) -> i32 {
    // SAFETY: the caller gives a node that no other call uses, and `len` bytes.
    done(|| unsafe { change(node)?.push_frame(stream, captured_us, frame, bytes(data, len)?) })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_stream_close(node: *mut Node, stream: u32) -> i32 {
    // SAFETY: the caller gives a node that no other call uses.
    done(|| unsafe { change(node) }?.close_stream(stream))
}

// ---- pipes ----

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_node_open_pipe(
    node: *mut Node,
    peer: u64,
    label: *const c_void,
    len: usize,
    pipe: *mut u32,
) -> i32 {
    done(|| {
        if pipe.is_null() {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        // SAFETY: the caller gives a node that no other call uses, `len` bytes, and room for a
        // number.
        unsafe { write(pipe, change(node)?.open_pipe(peer, bytes(label, len)?)?) }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_pipe_accept(node: *mut Node, pipe: u32) -> i32 {
    // SAFETY: the caller gives a node that no other call uses.
    done(|| unsafe { change(node) }?.accept_pipe(pipe))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_pipe_write(
    node: *mut Node,
    pipe: u32,
    data: *const c_void,
    len: usize,
    taken: *mut usize,
) -> i32 {
    done(|| {
        if taken.is_null() {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        // SAFETY: the caller gives a node that no other call uses, `len` bytes, and room for a
        // number.
        unsafe { write(taken, change(node)?.write_pipe(pipe, bytes(data, len)?)?) }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_pipe_finish(node: *mut Node, pipe: u32) -> i32 {
    // SAFETY: the caller gives a node that no other call uses.
    done(|| unsafe { change(node) }?.finish_pipe(pipe))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_pipe_stop(node: *mut Node, pipe: u32, code: u32) -> i32 {
    done(|| {
        let code = u16::try_from(code).map_err(|_| VELARK_ERROR_ARGUMENT)?;
        // SAFETY: the caller gives a node that no other call uses.
        unsafe { change(node) }?.stop_pipe(pipe, code)
    })
}
