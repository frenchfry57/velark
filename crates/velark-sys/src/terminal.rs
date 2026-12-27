//! The whole terminal for one program: a screen to draw on, and every key at once.
//!
//! A terminal normally hands over whole lines and shows what is typed. A program that draws
//! wants neither, and must undo it whatever happens, or the shell is of no use afterwards.
//!
//! Read keys with [`std::io::stdin`], from a thread of its own because it blocks. They come
//! as text, special ones as escape sequences (`\x1b[A` is the arrow up), also on Windows.
//! Ctrl-C is a key like any other (`\x03`), so the program has to act on it.
use std::{
    io::{self, IsTerminal},
    sync::{
        Once, OnceLock,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
};

/// Another screen, so that what was there comes back, without a cursor.
const ENTER: &[u8] = b"\x1b[?1049h\x1b[?25l\x1b[2J";
const LEAVE: &[u8] = b"\x1b[0m\x1b[?25h\x1b[?1049l";

/// How the terminal was before the first `take`.
static BEFORE: OnceLock<system::Mode> = OnceLock::new();
static TAKEN: AtomicBool = AtomicBool::new(false);

/// The terminal is ours until this is dropped.
///
/// It is also given back when a signal ends the program, or Ctrl-Break on Windows. Not after
/// `SIGKILL`, `abort` or `exit`. A panic drops this only if it unwinds through its owner, so
/// call [`give_back`] in a panic hook: then the message can be read as well.
#[derive(Debug)]
#[must_use = "the terminal is given back when this is dropped"]
pub struct Screen(());

impl Screen {
    /// Fails if standard input or output is not a terminal, or this one is taken.
    pub fn take() -> io::Result<Self> {
        if !io::stdout().is_terminal() {
            return Err(io::Error::other("the output is not a terminal"));
        }
        let now = system::mode()?;
        if TAKEN.swap(true, SeqCst) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        // From here on dropping it cleans up.
        let screen = Self(());
        let before = BEFORE.get_or_init(|| now);
        static WATCH: Once = Once::new();
        WATCH.call_once(system::give_back_at_the_end);
        system::set(&before.raw())?;
        system::write(ENTER)?;
        Ok(screen)
    }
}
impl Drop for Screen {
    fn drop(&mut self) {
        give_back();
    }
}

/// Make the terminal what it was before [`Screen::take`]. Does nothing if it is not taken.
pub fn give_back() {
    // A signal may come in the middle of this and do all of it again, which does no harm.
    // So the mark goes last. No lock and no memory from the heap, for the same reason.
    if TAKEN.load(SeqCst)
        && let Some(before) = BEFORE.get()
    {
        let _ = system::write(LEAVE);
        let _ = system::set(before);
        TAKEN.store(false, SeqCst);
    }
}

/// Columns and rows of the terminal behind standard output, if there is one that knows.
pub fn size() -> Option<(u16, u16)> {
    system::size().filter(|&(columns, rows)| columns > 0 && rows > 0)
}

#[cfg(unix)]
mod system {
    use super::give_back;
    use std::{
        ffi::{c_ulong, c_void},
        io,
    };

    #[cfg(any(target_os = "linux", target_os = "android"))]
    pub use linux::*;
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    pub use others::*;

    unsafe extern "C" {
        fn ioctl(file: i32, request: c_ulong, ...) -> i32;
        #[link_name = "write"]
        fn write_to(file: i32, bytes: *const c_void, count: usize) -> isize;
        fn signal(number: i32, handler: usize) -> usize;
        fn raise(number: i32) -> i32;
    }
    const INPUT: i32 = 0;
    const OUTPUT: i32 = 1;

    /// Straight to the system, since a signal handler must not wait for the lock of `stdout`.
    pub fn write(mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            // SAFETY: the system reads at most `bytes.len()` bytes from `bytes`.
            let n = unsafe { write_to(OUTPUT, bytes.as_ptr().cast(), bytes.len()) };
            match usize::try_from(n) {
                Ok(n) => bytes = bytes.get(n..).unwrap_or_default(),
                Err(_) => {
                    let e = io::Error::last_os_error();
                    if e.kind() != io::ErrorKind::Interrupted {
                        return Err(e);
                    }
                }
            }
        }
        Ok(())
    }

    /// `struct winsize`
    #[repr(C)]
    #[derive(Default)]
    struct Size {
        rows: u16,
        columns: u16,
        pixels: [u16; 2],
    }
    pub fn size() -> Option<(u16, u16)> {
        let mut size = Size::default();
        // SAFETY: this request writes one `Size` to where it is told.
        let done = unsafe { ioctl(OUTPUT, GET_SIZE, &raw mut size) };
        (done == 0).then_some((size.columns, size.rows))
    }

    /// SIGHUP, SIGINT, SIGQUIT and SIGTERM, which have the same numbers everywhere.
    const DEADLY: [i32; 4] = [1, 2, 3, 15];
    const DEFAULT: usize = 0;

    extern "C" fn on_signal(number: i32) {
        give_back();
        // SAFETY: both may be called in a signal handler. The signal now does what it did
        // without us, as soon as this returns.
        unsafe {
            signal(number, DEFAULT);
            raise(number);
        }
    }
    pub fn give_back_at_the_end() {
        for number in DEADLY {
            // SAFETY: the handler lives forever and only makes calls that are allowed in
            // one: it loads atomics, writes, and sets the mode.
            unsafe {
                let before = signal(number, on_signal as extern "C" fn(i32) as usize);
                // The program, or who started it, has a plan of its own.
                if before != DEFAULT {
                    signal(number, before);
                }
            }
        }
    }

    /// The system call itself. The functions of the C library are missing on older Android.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    mod linux {
        use super::{INPUT, ioctl};
        use std::{ffi::c_ulong, io};

        // A few architectures number these and the flags in their own way.
        const USUAL: bool = !cfg!(any(
            target_arch = "mips",
            target_arch = "mips64",
            target_arch = "powerpc",
            target_arch = "powerpc64",
            target_arch = "sparc",
            target_arch = "sparc64"
        ));
        const GET_MODE: c_ulong = 0x5401;
        const SET_MODE: c_ulong = 0x5402;
        pub const GET_SIZE: c_ulong = 0x5413;

        /// `struct termios` of the kernel, which differs from that of the C library.
        #[repr(C)]
        #[derive(Clone, Debug, Default, PartialEq, Eq)]
        pub struct Mode {
            input: u32,
            output: u32,
            control: u32,
            local: u32,
            line: u8,
            keys: [u8; 19],
        }
        // BRKINT, INPCK, ISTRIP, ICRNL and IXON.
        const INPUT_FLAGS: u32 = 0o2 | 0o20 | 0o40 | 0o400 | 0o2000;
        // ISIG, ICANON, ECHO and IEXTEN.
        const LOCAL_FLAGS: u32 = 0o1 | 0o2 | 0o10 | 0o100000;
        const VTIME: usize = 5;
        const VMIN: usize = 6;
        impl Mode {
            pub fn raw(&self) -> Self {
                let mut raw = self.clone();
                raw.input &= !INPUT_FLAGS;
                raw.local &= !LOCAL_FLAGS;
                // A read returns as soon as there is one byte.
                raw.keys[VMIN] = 1;
                raw.keys[VTIME] = 0;
                raw
            }
        }
        pub fn mode() -> io::Result<Mode> {
            mode_of(INPUT)
        }
        pub fn set(mode: &Mode) -> io::Result<()> {
            set_of(INPUT, mode)
        }
        pub fn mode_of(file: i32) -> io::Result<Mode> {
            if !USUAL {
                return Err(io::ErrorKind::Unsupported.into());
            }
            let mut mode = Mode::default();
            // SAFETY: this request writes one `Mode` to where it is told.
            match unsafe { ioctl(file, GET_MODE, &raw mut mode) } {
                0 => Ok(mode),
                _ => Err(io::Error::last_os_error()),
            }
        }
        pub fn set_of(file: i32, mode: &Mode) -> io::Result<()> {
            // SAFETY: this request reads one `Mode` from where it is told.
            match unsafe { ioctl(file, SET_MODE, &raw const *mode) } {
                0 => Ok(()),
                _ => Err(io::Error::last_os_error()),
            }
        }
    }

    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    mod others {
        use super::INPUT;
        use std::{ffi::c_ulong, io};

        pub const GET_SIZE: c_ulong = 0x4008_7468;

        /// `struct termios`, which each system lays out in its own way. Nothing here looks
        /// into it, so it only has to be large enough: the largest has 72 bytes.
        #[repr(C)]
        #[derive(Clone, Debug)]
        pub struct Mode([u64; 32]);

        unsafe extern "C" {
            fn tcgetattr(file: i32, to: *mut Mode) -> i32;
            fn tcsetattr(file: i32, when: i32, from: *const Mode) -> i32;
            fn cfmakeraw(mode: *mut Mode);
        }
        const NOW: i32 = 0;

        impl Mode {
            pub fn raw(&self) -> Self {
                let mut raw = self.clone();
                // SAFETY: changes a mode that the system has filled.
                unsafe { cfmakeraw(&mut raw) };
                raw
            }
        }
        pub fn mode() -> io::Result<Mode> {
            let mut mode = Mode([0; 32]);
            // SAFETY: the system writes its `struct termios`, for which there is room.
            match unsafe { tcgetattr(INPUT, &mut mode) } {
                0 => Ok(mode),
                _ => Err(io::Error::last_os_error()),
            }
        }
        pub fn set(mode: &Mode) -> io::Result<()> {
            // SAFETY: reads a mode that the system has filled.
            match unsafe { tcsetattr(INPUT, NOW, mode) } {
                0 => Ok(()),
                _ => Err(io::Error::last_os_error()),
            }
        }
    }
}

#[cfg(windows)]
mod system {
    use super::give_back;
    use std::{
        ffi::c_void,
        io::{self, Write},
    };

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetStdHandle(which: u32) -> *mut c_void;
        fn GetConsoleMode(console: *mut c_void, mode: *mut u32) -> i32;
        fn SetConsoleMode(console: *mut c_void, mode: u32) -> i32;
        fn GetConsoleScreenBufferInfo(console: *mut c_void, info: *mut Info) -> i32;
        fn SetConsoleCtrlHandler(handler: extern "system" fn(u32) -> i32, add: i32) -> i32;
    }
    const INPUT: u32 = -10i32 as u32;
    const OUTPUT: u32 = -11i32 as u32;

    // ENABLE_PROCESSED_INPUT, ENABLE_LINE_INPUT and ENABLE_ECHO_INPUT.
    const LINES: u32 = 1 | 2 | 4;
    /// Special keys come as escape sequences, as elsewhere.
    const VIRTUAL_TERMINAL_INPUT: u32 = 0x200;
    // ENABLE_PROCESSED_OUTPUT and ENABLE_VIRTUAL_TERMINAL_PROCESSING.
    const SEQUENCES: u32 = 1 | 4;

    #[derive(Clone, Debug)]
    pub struct Mode {
        input: u32,
        output: u32,
    }
    impl Mode {
        pub fn raw(&self) -> Self {
            Self {
                input: self.input & !LINES | VIRTUAL_TERMINAL_INPUT,
                output: self.output | SEQUENCES,
            }
        }
    }
    pub fn mode() -> io::Result<Mode> {
        let get = |which| {
            let mut mode = 0;
            // SAFETY: writes one number. A handle that is no console is refused.
            match unsafe { GetConsoleMode(GetStdHandle(which), &mut mode) } {
                0 => Err(io::Error::last_os_error()),
                _ => Ok(mode),
            }
        };
        Ok(Mode {
            input: get(INPUT)?,
            output: get(OUTPUT)?,
        })
    }
    pub fn set(mode: &Mode) -> io::Result<()> {
        let set = |which, mode| {
            // SAFETY: takes plain numbers. A handle that is no console is refused.
            match unsafe { SetConsoleMode(GetStdHandle(which), mode) } {
                0 => Err(io::Error::last_os_error()),
                _ => Ok(()),
            }
        };
        // One must not keep the other from being set.
        let input = set(INPUT, mode.input);
        set(OUTPUT, mode.output).and(input)
    }
    pub fn write(bytes: &[u8]) -> io::Result<()> {
        let mut out = io::stdout();
        out.write_all(bytes)?;
        out.flush()
    }

    /// `CONSOLE_SCREEN_BUFFER_INFO`
    #[repr(C)]
    #[derive(Default)]
    struct Info {
        size: [i16; 2],
        cursor: [i16; 2],
        attributes: u16,
        /// Left, top, right and bottom of what is visible, the last two included.
        window: [i16; 4],
        largest: [i16; 2],
    }
    pub fn size() -> Option<(u16, u16)> {
        let mut info = Info::default();
        // SAFETY: writes one `Info`. A handle that is no console is refused.
        let done = unsafe { GetConsoleScreenBufferInfo(GetStdHandle(OUTPUT), &mut info) };
        let [left, top, right, bottom] = info.window.map(i32::from);
        let sides = (
            u16::try_from(right - left + 1).ok()?,
            u16::try_from(bottom - top + 1).ok()?,
        );
        (done != 0).then_some(sides)
    }

    /// The system calls it in a thread of its own, for Ctrl-Break and when the window closes.
    extern "system" fn on_end(_: u32) -> i32 {
        give_back();
        // Not dealt with, so that the program ends as it would have.
        0
    }
    pub fn give_back_at_the_end() {
        // SAFETY: the handler lives forever.
        unsafe { SetConsoleCtrlHandler(on_end, 1) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A terminal of its own, since a test has none or must not touch it.
    #[test]
    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn a_terminal_becomes_raw_and_is_restored() {
        use std::os::fd::AsRawFd;
        let mut options = std::fs::OpenOptions::new();
        let Ok(pty) = options.read(true).write(true).open("/dev/ptmx") else {
            eprintln!("skipped: no terminals here");
            return;
        };
        let file = pty.as_raw_fd();
        let before = system::mode_of(file).unwrap();
        let raw = before.raw();
        assert_ne!(before, raw);
        system::set_of(file, &raw).unwrap();
        assert_eq!(system::mode_of(file).unwrap(), raw);
        system::set_of(file, &before).unwrap();
        assert_eq!(system::mode_of(file).unwrap(), before);
    }

    #[test]
    fn what_is_no_terminal_is_left_alone() {
        // Tests run with and without a terminal. Without one, nothing may be changed.
        if !io::stdout().is_terminal() {
            assert!(Screen::take().is_err());
            assert!(!TAKEN.load(SeqCst));
        }
        give_back();
    }
}
