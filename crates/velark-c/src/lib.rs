//! `velark-native` for C and every language that can call it. `include/velark.h` says how to
//! use it, and this file says nothing that is not there.
//!
//! With `velark-sys` this is the only crate with unsafe code: pointers from outside cannot be
//! checked. Each function turns them into references first and leaves the rest to safe code.
#![allow(clippy::missing_safety_doc)] // It is in the header, for those who need it.
#![warn(clippy::undocumented_unsafe_blocks)]
mod constants;
#[cfg(feature = "kit")]
pub mod kit;
mod socket;
#[cfg(test)]
mod tests;

pub use constants::*;
pub use socket::Socket;

use std::{
    ffi::{CStr, c_char, c_void},
    net::SocketAddr,
    panic::{AssertUnwindSafe, catch_unwind},
    time::Duration,
};
use velark_native::{ChannelConfig, Config, Identity, PublicKey, ResumeToken};

type Failure = i32;
type Outcome<T = ()> = Result<T, Failure>;

/// `velark_event`
#[repr(C)]
pub struct RawEvent {
    pub kind: u32,
    pub session: u32,
    pub channel: u32,
    pub reason: u32,
    pub code: u32,
    pub data: *const u8,
    pub len: usize,
    pub key: [u8; 32],
}

/// Run `f` and return its code. A panic must not travel into the caller's language.
fn guard(f: impl FnOnce() -> Outcome<i32>) -> i32 {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(code) | Err(code)) => code,
        Err(_) => VELARK_ERROR_INTERNAL,
    }
}
fn done(f: impl FnOnce() -> Outcome) -> i32 {
    guard(|| f().map(|()| 0))
}

/// # Safety
/// `at` is null or points to a `T` that nobody changes for `'a`.
unsafe fn read<'a, T>(at: *const T) -> Outcome<&'a T> {
    // SAFETY: as the caller promises.
    unsafe { at.as_ref() }.ok_or(VELARK_ERROR_ARGUMENT)
}
/// # Safety
/// `at` is null or points to a `T` that nobody else uses for `'a`.
unsafe fn change<'a, T>(at: *mut T) -> Outcome<&'a mut T> {
    // SAFETY: as the caller promises.
    unsafe { at.as_mut() }.ok_or(VELARK_ERROR_ARGUMENT)
}
/// # Safety
/// `data` is null or points to `len` bytes that nobody changes for `'a`.
unsafe fn bytes<'a>(data: *const c_void, len: usize) -> Outcome<&'a [u8]> {
    match (data.is_null(), len) {
        (_, 0) => Ok(&[]),
        (true, _) => Err(VELARK_ERROR_ARGUMENT),
        // No memory is that large, and a slice must not be.
        (_, len) if isize::try_from(len).is_err() => Err(VELARK_ERROR_TOO_LARGE),
        // SAFETY: as the caller promises.
        (false, len) => Ok(unsafe { std::slice::from_raw_parts(data.cast(), len) }),
    }
}
/// Write to memory that may hold anything yet.
/// # Safety
/// `at` is null or valid for writing a `T`.
unsafe fn write<T>(at: *mut T, value: T) -> Outcome {
    if at.is_null() {
        return Err(VELARK_ERROR_ARGUMENT);
    }
    // SAFETY: as the caller promises.
    unsafe { at.write(value) };
    Ok(())
}
/// # Safety
/// `text` is null or a string that ends in 0.
unsafe fn address(text: *const c_char) -> Outcome<SocketAddr> {
    if text.is_null() {
        return Err(VELARK_ERROR_ARGUMENT);
    }
    // SAFETY: as the caller promises.
    let text = unsafe { CStr::from_ptr(text) };
    let text = text.to_str().map_err(|_| VELARK_ERROR_ADDRESS)?;
    text.parse().map_err(|_| VELARK_ERROR_ADDRESS)
}
/// # Safety
/// `into` is null or valid for writing `capacity` bytes.
unsafe fn put_text(text: &str, into: *mut c_char, capacity: usize) -> Outcome {
    if into.is_null() {
        return Err(VELARK_ERROR_ARGUMENT);
    }
    if text.len() >= capacity {
        return Err(VELARK_ERROR_TOO_LARGE);
    }
    // SAFETY: there is room for the text and the 0, and it cannot overlap with ours.
    unsafe {
        text.as_ptr()
            .copy_to_nonoverlapping(into.cast(), text.len());
        into.add(text.len()).write(0);
    }
    Ok(())
}
fn small<T: TryFrom<u64>>(value: u64) -> Outcome<T> {
    value.try_into().map_err(|_| VELARK_ERROR_ARGUMENT)
}
fn byte(value: u32) -> Outcome<u8> {
    small(value.into())
}
fn switch(value: u64) -> Outcome<bool> {
    match value {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(VELARK_ERROR_ARGUMENT),
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn velark_abi() -> u32 {
    VELARK_ABI
}

#[unsafe(no_mangle)]
pub extern "C" fn velark_error_text(error: i32) -> *const c_char {
    let text = match error {
        0.. => c"no error",
        VELARK_ERROR_ARGUMENT => c"a null pointer or a value outside its range",
        VELARK_ERROR_ADDRESS => c"not an address with a port",
        VELARK_ERROR_CONFIG => c"the settings contradict each other",
        VELARK_ERROR_SYSTEM => c"the operating system refused",
        VELARK_ERROR_NOT_CONNECTED => c"no such session, or not connected yet",
        VELARK_ERROR_UNKNOWN_CHANNEL => c"unknown channel",
        VELARK_ERROR_TOO_LARGE => c"too large",
        VELARK_ERROR_FULL => c"too much is waiting",
        VELARK_ERROR_INTERNAL => c"a bug in Velark",
        VELARK_ERROR_GONE => c"it has ended",
        VELARK_ERROR_REFUSED => c"refused by the other side",
        VELARK_ERROR_WRONG_ROLE => c"only a server, or only a client, can do this",
        VELARK_ERROR_NOT_RUN => c"the time ran out before it was started",
        VELARK_ERROR_UNKNOWN => c"it may have run or not",
        VELARK_ERROR_UNSUPPORTED => c"the other side cannot do this",
        _ => c"unknown error",
    };
    text.as_ptr()
}

// ---- keys ----

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_key_generate(
    secret: *mut [u8; 32],
    public_key: *mut [u8; 32],
) -> i32 {
    done(|| {
        if secret.is_null() || public_key.is_null() {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        let id = Identity::generate().map_err(|_| VELARK_ERROR_SYSTEM)?;
        // SAFETY: the caller gives two buffers of 32 bytes.
        unsafe {
            write(secret, *id.private())?;
            write(public_key, id.public())
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_key_public(
    secret: *const [u8; 32],
    public_key: *mut [u8; 32],
) -> i32 {
    done(|| {
        // SAFETY: the caller gives two buffers of 32 bytes.
        unsafe {
            let id = Identity::from_private(*read(secret)?);
            write(public_key, id.public())
        }
    })
}

// ---- settings ----

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_config_new(secret: *const [u8; 32]) -> *mut Config {
    let made = catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: the caller gives 32 bytes.
        let secret = unsafe { read(secret) }.ok()?;
        let config = Config::new(Identity::from_private(*secret), vec![]);
        Some(Box::into_raw(Box::new(config)))
    }));
    made.ok().flatten().unwrap_or(std::ptr::null_mut())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_config_free(config: *mut Config) {
    // SAFETY: it came from `velark_config_new`, and the caller frees it once.
    unsafe { free(config) }
}
/// # Safety
/// `at` is null or came from `Box::into_raw` and is not used again.
unsafe fn free<T>(at: *mut T) {
    if !at.is_null() {
        // SAFETY: as the caller promises.
        let it = unsafe { Box::from_raw(at) };
        let _ = catch_unwind(AssertUnwindSafe(|| drop(it)));
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_config_channel(config: *mut Config, id: u32, mode: u32) -> i32 {
    done(|| {
        // SAFETY: the caller gives a config that no other call uses.
        let config = unsafe { change(config) }?;
        let id = byte(id)?;
        if config.channels.iter().any(|c| c.id == id) {
            return Err(VELARK_ERROR_CONFIG);
        }
        config.channels.push(match mode {
            VELARK_UNORDERED => ChannelConfig::unordered(id),
            VELARK_LATEST => ChannelConfig::latest(id),
            VELARK_RELIABLE => ChannelConfig::reliable(id),
            _ => return Err(VELARK_ERROR_ARGUMENT),
        });
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_config_channel_set(
    config: *mut Config,
    id: u32,
    setting: u32,
    value: u64,
) -> i32 {
    done(|| {
        // SAFETY: the caller gives a config that no other call uses.
        let config = unsafe { change(config) }?;
        let mut channels = config.channels.iter_mut();
        let c = channels.find(|c| u32::from(c.id) == id);
        let c = c.ok_or(VELARK_ERROR_UNKNOWN_CHANNEL)?;
        match setting {
            VELARK_CHANNEL_PRIORITY => c.priority = small(value)?,
            VELARK_CHANNEL_MAX_MESSAGE => c.max_message = small(value)?,
            VELARK_CHANNEL_QUEUE_BYTES => c.queue_bytes = small(value)?,
            VELARK_CHANNEL_MAX_AGE_MS => c.max_age = span(value)?,
            VELARK_CHANNEL_WINDOW => c.window = small(value)?,
            VELARK_CHANNEL_ORDERED => c.ordered = switch(value)?,
            VELARK_CHANNEL_REPAIR => c.repair = switch(value)?,
            VELARK_CHANNEL_EARLY => c.early = switch(value)?,
            VELARK_CHANNEL_PROMPT => c.prompt = switch(value)?,
            _ => return Err(VELARK_ERROR_ARGUMENT),
        }
        Ok(())
    })
}
/// Milliseconds, or 0 for none.
fn span(ms: u64) -> Outcome<Option<Duration>> {
    let ms: u32 = small(ms)?;
    Ok((ms > 0).then(|| Duration::from_millis(ms.into())))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_config_set(config: *mut Config, setting: u32, value: u64) -> i32 {
    done(|| {
        // SAFETY: the caller gives a config that no other call uses.
        let config = unsafe { change(config) }?;
        match setting {
            VELARK_MAX_SESSIONS => config.max_sessions = small(value)?,
            VELARK_MAX_SESSIONS_PER_PEER => config.max_sessions_per_peer = small(value)?,
            VELARK_MAX_STRANGERS => config.max_strangers = small(value)?,
            VELARK_MAX_STRANGERS_PER_HOST => config.max_strangers_per_host = small(value)?,
            VELARK_SESSION_QUEUE_BYTES => config.session_queue_bytes = small(value)?,
            VELARK_IDLE_TIMEOUT_MS => {
                config.idle_timeout = span(value)?.ok_or(VELARK_ERROR_ARGUMENT)?;
            }
            VELARK_KEEPALIVE_MS => config.keepalive = span(value)?,
            VELARK_PADDING => config.padding = small(value)?,
            _ => return Err(VELARK_ERROR_ARGUMENT),
        }
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_config_allow(config: *mut Config, key: *const PublicKey) -> i32 {
    done(|| {
        // SAFETY: the caller gives a config that no other call uses, and 32 bytes.
        let (config, key) = unsafe { (change(config)?, read(key)?) };
        config.allowed_peers.insert(*key);
        Ok(())
    })
}

// ---- sockets ----

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_listen(
    config: *const Config,
    local: *const c_char,
    socket: *mut *mut Socket,
) -> i32 {
    done(|| {
        if socket.is_null() {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        // SAFETY: the caller gives a config that nobody changes meanwhile, and a string.
        let (config, local) = unsafe { (read(config)?, address(local)?) };
        let opened = Socket::listen(local, config.clone())?;
        // SAFETY: the caller gives room for a pointer.
        unsafe { write(socket, Box::into_raw(Box::new(opened))) }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_connect(
    config: *const Config,
    local: *const c_char,
    remote: *const c_char,
    key: *const PublicKey,
    socket: *mut *mut Socket,
    session: *mut u32,
) -> i32 {
    done(|| {
        if socket.is_null() || session.is_null() {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        // SAFETY: the caller gives a config that nobody changes meanwhile, a string and
        // 32 bytes.
        let (config, remote, key) = unsafe { (read(config)?, address(remote)?, read(key)?) };
        // SAFETY: the caller gives null or a string.
        let local = unsafe { local_for(local, remote) }?;
        let (opened, id) = Socket::dial(local, remote, *key, config.clone())?;
        // SAFETY: the caller gives room for a number and a pointer.
        unsafe {
            write(session, id)?;
            write(socket, Box::into_raw(Box::new(opened)))
        }
    })
}
/// # Safety
/// `local` is null or a string that ends in 0.
unsafe fn local_for(local: *const c_char, remote: SocketAddr) -> Outcome<SocketAddr> {
    match local.is_null() {
        true if remote.is_ipv4() => Ok(([0; 4], 0).into()),
        true => Ok(([0; 16], 0).into()),
        // SAFETY: as the caller promises.
        false => unsafe { address(local) },
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_connect_early(
    config: *const Config,
    local: *const c_char,
    remote: *const c_char,
    key: *const PublicKey,
    token: *const [u8; VELARK_TOKEN_BYTES],
    channel: u32,
    data: *const c_void,
    len: usize,
    socket: *mut *mut Socket,
    session: *mut u32,
) -> i32 {
    done(|| {
        if socket.is_null() || session.is_null() {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        // SAFETY: the caller gives a config that nobody changes meanwhile, a string and
        // 32 bytes.
        let (config, remote, key) = unsafe { (read(config)?, address(remote)?, read(key)?) };
        // SAFETY: the caller gives null or a string.
        let local = unsafe { local_for(local, remote) }?;
        // SAFETY: the caller gives null or a token.
        let token = unsafe { token.as_ref() }.map(|t| ResumeToken::from_bytes(*t));
        // SAFETY: the caller gives `len` bytes that nobody changes meanwhile.
        let message = unsafe { bytes(data, len) }?;
        let channel = byte(channel).map_err(|_| VELARK_ERROR_UNKNOWN_CHANNEL)?;
        let message = (!data.is_null()).then_some((channel, message));
        let dialed = Socket::dial_early(local, remote, *key, config.clone(), token, message);
        let (opened, id) = dialed?;
        // SAFETY: the caller gives room for a number and a pointer.
        unsafe {
            write(session, id)?;
            write(socket, Box::into_raw(Box::new(opened)))
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_resume_token(
    socket: *mut Socket,
    session: u32,
    token: *mut [u8; VELARK_TOKEN_BYTES],
) -> i32 {
    done(|| {
        // SAFETY: the caller gives a socket that no other call uses, and room for a token.
        unsafe {
            let found = change(socket)?.resume_token(session)?;
            write(token, found.to_bytes())
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_free(socket: *mut Socket) {
    // SAFETY: it came from `velark_listen` or `velark_connect`, and the caller frees it once.
    unsafe { free(socket) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_poll(
    socket: *mut Socket,
    wait_ms: u32,
    event: *mut RawEvent,
) -> i32 {
    guard(|| {
        if event.is_null() {
            return Err(VELARK_ERROR_ARGUMENT);
        }
        // SAFETY: the caller gives a socket that no other call uses.
        let socket = unsafe { change(socket) }?;
        let Some(next) = socket.next(Duration::from_millis(wait_ms.into()))? else {
            return Ok(0);
        };
        // SAFETY: the caller gives room for an event.
        unsafe { write(event, next) }?;
        Ok(1)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_send(
    socket: *mut Socket,
    session: u32,
    channel: u32,
    data: *const c_void,
    len: usize,
) -> i32 {
    done(|| {
        // SAFETY: the caller gives a socket that no other call uses.
        let socket = unsafe { change(socket) }?;
        // SAFETY: the caller gives `len` bytes that nobody changes meanwhile.
        let data = unsafe { bytes(data, len) }?;
        let channel = byte(channel).map_err(|_| VELARK_ERROR_UNKNOWN_CHANNEL)?;
        socket.send(session, channel, data)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_close(socket: *mut Socket, session: u32, code: u32) -> i32 {
    done(|| {
        // SAFETY: the caller gives a socket that no other call uses.
        unsafe { change(socket) }?.close(session, small(code.into())?)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_allow(socket: *mut Socket, key: *const PublicKey) -> i32 {
    done(|| {
        // SAFETY: the caller gives a socket that no other call uses, and 32 bytes.
        let (socket, key) = unsafe { (change(socket)?, read(key)?) };
        socket.allow(*key);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_revoke(socket: *mut Socket, key: *const PublicKey) -> i32 {
    done(|| {
        // SAFETY: the caller gives a socket that no other call uses, and 32 bytes.
        let (socket, key) = unsafe { (change(socket)?, read(key)?) };
        socket.revoke(key);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_rebind(socket: *mut Socket, local: *const c_char) -> i32 {
    done(|| {
        // SAFETY: the caller gives a socket that no other call uses, and a string.
        let (socket, local) = unsafe { (change(socket)?, address(local)?) };
        socket.rebind(local)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_stat(
    socket: *mut Socket,
    session: u32,
    stat: u32,
    value: *mut u64,
) -> i32 {
    done(|| {
        // SAFETY: the caller gives a socket that no other call uses, and room for a number.
        unsafe {
            let found = change(socket)?.stat(session, stat)?;
            write(value, found)
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_local_address(
    socket: *mut Socket,
    text: *mut c_char,
    capacity: usize,
) -> i32 {
    done(|| {
        // SAFETY: the caller gives a socket that no other call uses, and `capacity` bytes.
        unsafe {
            let at = change(socket)?.local_address()?;
            put_text(&at.to_string(), text, capacity)
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn velark_peer_address(
    socket: *mut Socket,
    session: u32,
    text: *mut c_char,
    capacity: usize,
) -> i32 {
    done(|| {
        // SAFETY: the caller gives a socket that no other call uses, and `capacity` bytes.
        unsafe {
            let at = change(socket)?.peer_address(session)?;
            put_text(&at.to_string(), text, capacity)
        }
    })
}
