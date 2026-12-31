//! Input is the canonical v00 carrier supplied by the host injector.
//! Invalid optional metadata is treated like a historical row.
use std::collections::BTreeSet;

#[derive(Clone)]
pub struct Source {
    pub(crate) parent: String,
    pub(crate) state: Option<String>,
}

impl std::fmt::Debug for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Source([redacted])")
    }
}

impl Source {
    /// The two allowed fields for host SDK extraction.
    #[must_use]
    pub fn fields(&self) -> (&str, Option<&str>) {
        (&self.parent, self.state.as_deref())
    }
    #[must_use]
    pub fn new(parent: &str, state: Option<&str>) -> Option<Self> {
        if parent.len() != 55 {
            return None;
        }
        let mut fields = parent.split('-');
        if fields.next() != Some("00") {
            return None;
        }
        for width in [32, 16, 2] {
            let field = fields.next()?;
            if field.len() != width
                || !field
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                || (width > 2 && field.bytes().all(|b| b == b'0'))
            {
                return None;
            }
        }
        let state = state.filter(|v| !v.is_empty());
        if fields.next().is_some() || state.is_some_and(|v| !valid_state(v)) {
            return None;
        }
        Some(Self {
            parent: parent.to_owned(),
            state: state.map(str::to_owned),
        })
    }
}

fn valid_key(k: &str) -> bool {
    let allowed = |part: &str| {
        part.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || b"_*/-".contains(&c))
    };
    if let Some((tenant, system)) = k.split_once('@') {
        (1..=241).contains(&tenant.len())
            && tenant.as_bytes()[0].is_ascii_alphanumeric()
            && allowed(tenant)
            && (1..=14).contains(&system.len())
            && system.as_bytes()[0].is_ascii_lowercase()
            && allowed(system)
    } else {
        (1..=256).contains(&k.len()) && k.as_bytes()[0].is_ascii_lowercase() && allowed(k)
    }
}
fn valid_state(state: &str) -> bool {
    let mut keys = BTreeSet::new();
    state.len() <= 512
        && state.split(',').all(|entry| {
            entry
                .trim_matches(' ')
                .split_once('=')
                .is_some_and(|(key, value)| {
                    keys.len() < 32
                        && valid_key(key)
                        && keys.insert(key)
                        && (1..=256).contains(&value.len())
                        && value.bytes().all(|b| (32..=126).contains(&b) && b != b'=')
                })
        })
}
#[test]
fn malformed_carrier_has_no_source() {
    let valid = "00-11111111111111111111111111111111-2222222222222222-00";
    assert!(Source::new(valid, Some("k=one,k=two")).is_none());
    assert!(Source::new(valid, Some("k=one")).is_some());
    assert!(
        Source::new(
            "00-00000000000000000000000000000000-2222222222222222-01",
            None
        )
        .is_none()
    );
}
