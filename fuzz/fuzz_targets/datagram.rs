//! A stream of hostile datagrams through the parser and both decoders.
#![no_main]
use libfuzzer_sys::fuzz_target;
use velark::{
    profile::{Map, Profile},
    session::{Decoder, Reject},
    wire::{Frame, Mode},
};

fn newer(last: Option<u32>, next: u32) -> bool {
    last.is_none_or(|last| next.wrapping_sub(last) as i32 > 0)
}

// The input is a run of datagrams, each behind a two byte length.
fuzz_target!(|input: &[u8]| {
    let mut map = Map::default();
    for channel in 0..4 {
        let profile = [Profile::GAME_STATE, Profile::VOICE][usize::from(channel % 2)];
        map.set(channel, Some(profile));
    }
    let (mut open, mut checked) = (Decoder::default(), Decoder::default());
    let (mut open_last, mut checked_last) = ([None; 256], [None; 256]);
    let mut rest = input;
    while let Some((len, tail)) = rest.split_first_chunk::<2>() {
        let len = usize::from(u16::from_be_bytes(*len)).min(tail.len());
        let (raw, tail) = tail.split_at(len);
        rest = tail;

        let specified = (6..=1106).contains(&raw.len()) && matches!(raw[0], 0x10 | 0x11);
        let bytes = bytes::Bytes::copy_from_slice(raw);
        let parsed = Frame::parse(raw);
        assert_eq!(parsed.is_ok(), specified);
        let frame = match parsed {
            Ok(frame) => frame,
            Err(e) => {
                assert!(matches!(open.decode(bytes.clone()), Err(got) if got == e));
                assert!(matches!(
                    checked.checked(bytes, &map),
                    Err(Reject::Invalid(got)) if got == e
                ));
                continue;
            }
        };
        let header = frame.header;
        let mut out = Vec::new();
        header.write(frame.payload, &mut out).unwrap();
        assert_eq!(out, raw);

        let latest = header.mode == Mode::Latest;
        let channel = usize::from(header.channel);
        let fresh = |seen: &mut [Option<u32>; 256]| {
            let ok = !latest || newer(seen[channel], header.sequence);
            if latest && ok {
                seen[channel] = Some(header.sequence);
            }
            ok
        };
        let message = open.decode(bytes.clone()).unwrap();
        assert_eq!(message.is_some(), fresh(&mut open_last));
        // Channels 0 to 3 are allowed, alternating latest and unordered.
        let permitted = header.channel < 4 && latest == (header.channel % 2 == 0);
        match checked.checked(bytes, &map) {
            Ok(message) => {
                assert!(permitted);
                assert_eq!(message.is_some(), fresh(&mut checked_last));
            }
            Err(e) => assert!(!permitted && e == Reject::Forbidden),
        }
    }
});
