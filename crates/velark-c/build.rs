//! Gives the shared library a name of its own. Without one, programs remember the folder in
//! which it was built, and do not start anywhere else.
fn main() {
    println!("cargo::rerun-if-changed=build.rs");
    let arguments: &[&str] = match std::env::var("CARGO_CFG_TARGET_OS").as_deref() {
        Ok("macos" | "ios") => &["-Wl,-install_name,@rpath/libvelark_c.dylib"],
        Ok("linux") => &["-Wl,-soname,libvelark_c.so"],
        // Android 15 and later also run with pages of 16 KiB.
        Ok("android") => &["-Wl,-soname,libvelark_c.so", "-Wl,-z,max-page-size=16384"],
        _ => &[],
    };
    for argument in arguments {
        println!("cargo::rustc-cdylib-link-arg={argument}");
    }
}
