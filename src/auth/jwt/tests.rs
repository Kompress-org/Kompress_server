use super::*;
use jsonwebtoken::Algorithm;

const SECRET: &[u8] = b"kompress-compatibility-secret";
const HEADER: &str = "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9";
const PAYLOAD: &str = "eyJzdWIiOiIwYjBkN2Y2ZS0zYzQzLTRmMGItOWYwZS02ZDNhM2MxZjJhNTEiLCJleHAiOjQxMDI0NDQ4MDAsImlhdCI6MTc2NzIyNTYwMCwiZXBvY2giOjMsInNpZCI6IjVhMmM4YTZlLThhMGUtNGQ1My05ZDhjLTBjNWY2YzFiN2U0MiIsImF1ZCI6ImM5YTFmM2Q0LTUyYjctNGE4Ni04YTU1LTdlMWQyYjljNGY2MCJ9";
/// HMAC-SHA256 over the two parts above, computed outside of this crate.
const SIGNATURE: &str = "o6Ye0lPzjAYHxt4UIjLPnhl9dzTprIcGc12FwRaJWU8";

fn keys() -> keys::Keys {
    keys::Keys::new(SECRET).unwrap()
}

fn claims() -> SessionClaims {
    SessionClaims {
        claims: Claims {
            sub: "0b0d7f6e-3c43-4f0b-9f0e-6d3a3c1f2a51".parse().unwrap(),
            exp: 4102444800,
            iat: 1767225600,
            epoch: 3,
        },
        sid: "5a2c8a6e-8a0e-4d53-9d8c-0c5f6c1b7e42".parse().unwrap(),
        aud: "c9a1f3d4-52b7-4a86-8a55-7e1d2b9c4f60".parse().unwrap(),
    }
}

/// Sessions opened before a library upgrade have to survive it.
#[test]
fn issued_tokens_stay_valid_and_new_ones_are_byte_identical() {
    let token = format!("{HEADER}.{PAYLOAD}.{SIGNATURE}");
    let session = verify(&keys(), &token).unwrap();
    let expected = claims();
    assert_eq!(session.claims.sub, expected.claims.sub);
    assert_eq!(session.claims.exp, expected.claims.exp);
    assert_eq!(session.claims.iat, expected.claims.iat);
    assert_eq!(session.claims.epoch, expected.claims.epoch);
    assert_eq!(session.sid, expected.sid);
    assert_eq!(session.aud, expected.aud);
    assert_eq!(sign(&keys(), &expected).unwrap(), token);
}

#[test]
fn forged_and_expired_tokens_are_refused() {
    let keys = keys();
    let other = keys::Keys::new(b"another-secret").unwrap();
    assert!(verify(&keys, &sign(&other, &claims()).unwrap()).is_err());

    let mut expired = claims();
    expired.claims.exp = Timestamp::now().as_second() - 1;
    assert!(verify(&keys, &sign(&keys, &expired).unwrap()).is_err());

    let mut changed = claims();
    changed.claims.epoch += 1;
    let changed = sign(&keys, &changed).unwrap();
    let payload = changed.split('.').nth(1).unwrap();
    assert!(verify(&keys, &format!("{HEADER}.{payload}.{SIGNATURE}")).is_err());
}

#[test]
fn only_the_algorithm_we_sign_with_is_accepted() {
    let keys = keys();
    // {"typ":"JWT","alg":"none"}
    let none = "eyJ0eXAiOiJKV1QiLCJhbGciOiJub25lIn0";
    assert!(verify(&keys, &format!("{none}.{PAYLOAD}.")).is_err());
    assert!(verify(&keys, &format!("{none}.{PAYLOAD}.{SIGNATURE}")).is_err());

    let longer = encode(&Header::new(Algorithm::HS512), &claims(), &keys.encoding).unwrap();
    assert!(verify(&keys, &longer).is_err());
}

#[test]
fn unknown_critical_extensions_are_refused_even_when_signed() {
    // {"typ":"JWT","alg":"HS256","crit":["policy"],"policy":"strict"}
    let header =
        "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiIsImNyaXQiOlsicG9saWN5Il0sInBvbGljeSI6InN0cmljdCJ9";
    let signature = "IwmoXrYbTAmneIOynn7VUo8-8LFJxlDz-AUN64mGqEs";
    assert!(verify(&keys(), &format!("{header}.{PAYLOAD}.{signature}")).is_err());
}

#[test]
fn an_empty_secret_is_refused() {
    assert!(matches!(
        keys::Keys::new(b""),
        Err(AuthError::ConfigError(_))
    ));
}
