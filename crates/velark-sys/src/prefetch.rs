//! Tell the processor what will be read soon.

/// Bytes that come into the cache at once. Some processors have more.
const LINE: usize = 64;

/// Begin to load `value` into the cache, without waiting for it. Without effect on
/// processors that this crate knows no instruction for.
#[inline]
pub fn prefetch<T>(value: &T) {
    let start = (value as *const T).cast::<u8>();
    let offset = start.addr() % LINE;
    let mut at = 0;
    while at < offset + size_of::<T>() {
        // Nothing is read through this address, so it need not lie within the value.
        line(start.wrapping_sub(offset).wrapping_add(at));
        at += LINE;
    }
}
#[inline]
fn line(at: *const u8) {
    #[cfg(target_arch = "aarch64")]
    // SAFETY: this only is a hint. It cannot fault and changes nothing a program can see.
    unsafe {
        std::arch::asm!(
            "prfm pldl1keep, [{at}]",
            at = in(reg) at,
            options(nostack, preserves_flags, readonly)
        );
    }
    #[cfg(target_arch = "x86_64")]
    // SAFETY: as above. Every processor of this kind has the instruction.
    unsafe {
        use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
        _mm_prefetch::<_MM_HINT_T0>(at.cast());
    }
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    let _ = at;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn any_value_will_do() {
        prefetch(&());
        prefetch(&1u8);
        let v = vec![7u8; 1000];
        prefetch(&v);
        prefetch::<[u8; 999]>(v[1..].try_into().unwrap());
        assert!(v.iter().all(|b| *b == 7));
    }
}
