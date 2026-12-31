#![cfg(feature = "iggy")]

use iggy::prelude::HeaderValue;

#[test]
fn single_field_capacity() {
    for (length, expected) in [(255, true), (256, false), (512, false)] {
        let state = if length == 512 {
            format!("a={},b={}", "x".repeat(254), "y".repeat(253))
        } else {
            format!("a={}", "x".repeat(length - 2))
        };
        assert_eq!(state.len(), length);
        assert_eq!(HeaderValue::try_from(state.as_str()).is_ok(), expected);
    }
}
