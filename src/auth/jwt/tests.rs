use super::*;

/// Signed with HMAC-SHA256 outside of this crate.
const TOKEN: &str = "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIwYjBkN2Y2ZS0zYzQzLTRmMGItOWYwZS02ZDNhM2MxZjJhNTEiLCJleHAiOjQxMDI0NDQ4MDAsImlhdCI6MTc2NzIyNTYwMCwiZXBvY2giOjMsInNpZCI6IjVhMmM4YTZlLThhMGUtNGQ1My05ZDhjLTBjNWY2YzFiN2U0MiIsImF1ZCI6ImM5YTFmM2Q0LTUyYjctNGE4Ni04YTU1LTdlMWQyYjljNGY2MCJ9.o6Ye0lPzjAYHxt4UIjLPnhl9dzTprIcGc12FwRaJWU8";

/// Sessions opened before a library upgrade have to survive it.
#[test]
fn issued_tokens_stay_valid_and_new_ones_are_byte_identical() {
    let keys = keys::Keys::new(b"kompress-compatibility-secret").unwrap();
    let mut validation = Validation::default();
    validation.validate_aud = false;
    let session = decode::<SessionClaims>(TOKEN, &keys.decoding, &validation)
        .unwrap()
        .claims;
    let id = |text: &str| text.parse::<Uuid>().unwrap();
    assert_eq!(session.claims.sub, id("0b0d7f6e-3c43-4f0b-9f0e-6d3a3c1f2a51"));
    assert_eq!(session.claims.exp, 4102444800);
    assert_eq!(session.claims.iat, 1767225600);
    assert_eq!(session.claims.epoch, 3);
    assert_eq!(session.sid, id("5a2c8a6e-8a0e-4d53-9d8c-0c5f6c1b7e42"));
    assert_eq!(session.aud, id("c9a1f3d4-52b7-4a86-8a55-7e1d2b9c4f60"));
    assert_eq!(
        encode(&Header::default(), &session, &keys.encoding).unwrap(),
        TOKEN
    );
}

#[test]
fn an_empty_secret_is_refused() {
    assert!(matches!(
        keys::Keys::new(b""),
        Err(AuthError::ConfigError(message)) if message == "JWT_SECRET must not be empty"
    ));
}
