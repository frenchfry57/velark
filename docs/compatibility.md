# What stays the same

Velark 0.1 is experimental, and it will change. This is what you can count on until then.

## Within 0.1.x

| | 0.1.1 and later 0.1 versions | 0.2 |
| --- | --- | --- |
| Rust API of `velark-native` and `velark-kit` | Your program still builds. New things may come | May change anything |
| C interface: `velark.h`, `velark_kit.h` | Programs keep working with a newer library, without a new build | May change. `VELARK_ABI` then goes up |
| Format on the network | Any 0.1 talks to any other 0.1 | May change. Old and new ends then do not connect |
| Oldest Rust that builds it | 1.89. A later 0.1 may need a newer one, and the changelog says so | |

Nothing tests two versions against each other yet, since this is the first. The fixed bytes in
`velark-interop` make a test fail if the format of `velark-native` changes by accident.

Update the server first. A newer client may otherwise ask for something that the server does not
know, and get `Unsupported`.

### Rust

* The usual rules of Cargo: `velark-kit = "0.1"` never takes 0.2 by itself.
* Errors, settings and the events of `velark-kit` can grow. Where that is planned, the type is marked
  `#[non_exhaustive]`, so a `match` needs an arm for the rest, and settings start from
  `Limits::default()` or `Config::new`.
* `velark-native` has three events: connected, message, closed. It gets no others in 0.1, so a
  `match` over them needs no such arm.
* `velark-sys` and `velark-direct` are parts of the other two and not for direct use. They can
  change in every version. So all four crates of one program need the same version.
* Everything else here is a tool, a test or an older library, and has no such promise.

### C, C++, C# and Python

* `velark_abi()` gives the number that the library was built with. The files for C# and Python
  compare it and refuse a library that does not fit.
* Numbers of settings, events and errors keep their meaning. New ones may come, so ignore an event
  that you do not know, and treat an unknown negative number as an error.
* `velark_event` and `velark_kit_event` keep their size and layout.
* Only what the headers list is part of it. Take the headers and the files for C# and Python from the
  same version as the library, or from an older 0.1.

### On the network

* Both ends say which version of the handshake they speak. An end that does not know it stays
  silent, so the other one runs into its time limit. No old version misreads a new one.
* `velark-kit` also exchanges a version and a list of abilities. What only one side can do is not
  used, or fails with `Unsupported`. Different versions end with `Reason::Version`.
* The channels of `velark-native` are not negotiated. Both ends need the same.

## What may change at any time

* How fast something is, how much bandwidth repairs take, and when exactly they are sent.
* The wording of error messages, and what `Debug` prints.
* Default settings, if a new value is better for most. The changelog says so.

## Where it runs

"Tested" means that every change runs the tests there, in CI. "Tried" means that the package of a
release is unpacked there and used from C, C++, C# and Python. "Built" means only that it compiles
and links.

| System | Rust | Library for C |
| --- | --- | --- |
| Linux x86_64, glibc | Tested | Tested and tried. glibc 2.28 or later |
| Windows x86_64 | Tested | Tested and tried. Windows 10 or later |
| macOS x86_64 | Tested | Tried. macOS 11 or later |
| macOS arm64 | Built | Built. macOS 11 or later. The release tries it only if GitHub has such a Mac free |
| Linux arm64, glibc | Built | Tried. glibc 2.28 or later |
| Android arm64 | Built | Built. Android 5.0 (API level 21) or later |
| Android x86_64 | Built | Built. The same |
| iOS arm64 | Built | Built. iOS 13 or later, not for the simulator |

Anything else may work and nobody has tried it, such as musl, 32-bit systems, FreeBSD, the iOS
simulator, Unity, Unreal and Godot. Browsers are impossible, because they offer no UDP.

**No version has been tested on a real network.** CI uses loopback, simulated networks and routers
of the Linux kernel on one machine.
