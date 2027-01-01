use data_encoding::HEXLOWER;
use ring::{
    aead,
    rand::{SecureRandom, SystemRandom},
};
use sha2::{Digest, Sha256};
use tonic::Status;
use totp_rs::{Algorithm, Builder};
use uuid::Uuid;

pub fn random<const N: usize>() -> Result<[u8; N], Status> {
    let mut bytes = [0; N];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| crate::error::internal("Secure randomness unavailable"))?;
    Ok(bytes)
}

pub fn encryption_key() -> Result<aead::LessSafeKey, Status> {
    let value = std::env::var("ERP_TOTP_ENCRYPTION_KEY")
        .map_err(|_| crate::i18n::status(tonic::Code::FailedPrecondition, "server-94e4b572955b"))?;
    let bytes = HEXLOWER
        .decode(value.as_bytes())
        .map_err(|_| crate::i18n::status(tonic::Code::FailedPrecondition, "server-5e03d08dfba7"))?;
    let key = aead::UnboundKey::new(&aead::AES_256_GCM, &bytes)
        .map_err(|_| crate::i18n::status(tonic::Code::FailedPrecondition, "server-3c2b1bd9dd90"))?;
    Ok(aead::LessSafeKey::new(key))
}

pub fn seal(key: &aead::LessSafeKey, user: Uuid, secret: &[u8]) -> Result<Vec<u8>, Status> {
    let nonce = random::<12>()?;
    let mut encrypted = secret.to_vec();
    key.seal_in_place_append_tag(
        aead::Nonce::assume_unique_for_key(nonce),
        aead::Aad::from(user.as_bytes()),
        &mut encrypted,
    )
    .map_err(|_| crate::error::internal("Could not encrypt authenticator secret"))?;
    Ok([nonce.as_slice(), encrypted.as_slice()].concat())
}

pub fn open(key: &aead::LessSafeKey, user: Uuid, encrypted: &[u8]) -> Result<Vec<u8>, Status> {
    let nonce: [u8; 12] = encrypted
        .get(..12)
        .and_then(|v| v.try_into().ok())
        .ok_or_else(|| crate::error::internal("Invalid encrypted authenticator secret"))?;
    let mut data = encrypted[12..].to_vec();
    let plain = key
        .open_in_place(
            aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::from(user.as_bytes()),
            &mut data,
        )
        .map_err(|_| {
            crate::error::internal(
                "Authenticator secret cannot be decrypted; check the server encryption key",
            )
        })?;
    Ok(plain.to_vec())
}

fn authenticator(secret: &[u8]) -> Builder {
    Builder::new()
        .with_algorithm(Algorithm::SHA1)
        .with_digits(6)
        .with_step_duration(30)
        .with_skew(1)
        .with_secret(secret)
}

pub fn verify(
    secret: &[u8],
    supplied: &str,
    now: jiff::Timestamp,
    last_step: i64,
) -> Result<Option<i64>, Status> {
    let Ok(now) = u64::try_from(now.as_second()) else {
        return Ok(None);
    };
    let totp = authenticator(secret)
        .build()
        .map_err(crate::error::internal)?;
    Ok(totp
        .check(supplied, now)
        .and_then(|step| i64::try_from(step).ok())
        .filter(|step| *step > last_step))
}

pub fn token() -> Result<String, Status> {
    Ok(HEXLOWER.encode(&random::<32>()?))
}
pub fn token_hash(value: &str) -> Result<Vec<u8>, Status> {
    if value.len() != 64 || HEXLOWER.decode(value.as_bytes()).is_err() {
        return Err(crate::i18n::status(
            tonic::Code::Unauthenticated,
            "server-cbd9b8edf3d7",
        ));
    }
    Ok(Sha256::digest(value.as_bytes()).to_vec())
}
pub fn recovery_hash(value: &str) -> Option<Vec<u8>> {
    let canonical = value.replace('-', "").to_ascii_uppercase();
    if canonical.len() != 32 || !canonical.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(hash_recovery_canonical(&canonical))
}
fn hash_recovery_canonical(value: &str) -> Vec<u8> {
    Sha256::digest(value.as_bytes()).to_vec()
}
pub fn recovery_codes() -> Result<(Vec<String>, Vec<Vec<u8>>), Status> {
    let mut codes = Vec::new();
    let mut hashes = Vec::new();
    for _ in 0..10 {
        let raw = HEXLOWER.encode(&random::<16>()?).to_ascii_uppercase();
        hashes.push(hash_recovery_canonical(&raw));
        codes.push(
            raw.chars()
                .collect::<Vec<_>>()
                .chunks(8)
                .map(|v| v.iter().collect::<String>())
                .collect::<Vec<_>>()
                .join("-"),
        );
    }
    Ok((codes, hashes))
}
pub fn provisioning(
    secret: &[u8],
    user: &str,
    server: Uuid,
) -> Result<(String, String, String), Status> {
    let totp = authenticator(secret)
        .with_account_name(user.replace(':', " - "))
        .with_issuer(Some(format!("kompress {}", &server.to_string()[..8])))
        .build()
        .map_err(crate::error::internal)?;
    Ok((
        totp.secret().to_base32(),
        totp.to_url().map_err(crate::error::internal)?,
        totp.to_qr_base64().map_err(crate::error::internal)?,
    ))
}

#[cfg(test)]
pub(super) fn current_code(secret: &[u8]) -> String {
    authenticator(secret)
        .build()
        .unwrap()
        .generate(u64::try_from(crate::connection_management::sessions::now().as_second()).unwrap())
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rfc6238_sha1_vectors_with_six_digits() {
        for (time, expected) in [
            (59, "287082"),
            (1111111109, "081804"),
            (1111111111, "050471"),
            (1234567890, "005924"),
            (2000000000, "279037"),
            (20000000000, "353130"),
        ] {
            assert_eq!(
                authenticator(b"12345678901234567890")
                    .build()
                    .unwrap()
                    .generate(time as u64)
                    .to_string(),
                expected
            );
            assert_eq!(
                verify(
                    b"12345678901234567890",
                    expected,
                    jiff::Timestamp::from_second(time).unwrap(),
                    -1
                )
                .unwrap(),
                Some(time / 30)
            );
            assert!(
                verify(
                    b"12345678901234567890",
                    expected,
                    jiff::Timestamp::from_second(time).unwrap(),
                    time / 30
                )
                .unwrap()
                .is_none()
            );
        }
    }
    #[test]
    fn stored_recovery_and_token_hashes_keep_their_value() {
        assert_eq!(
            HEXLOWER.encode(&recovery_hash(&["aaaaaaaa"; 4].join("-")).unwrap()),
            "22a48051594c1949deed7040850c1f0f8764537f5191be56732d16a54c1d8153"
        );
        assert_eq!(
            HEXLOWER.encode(&token_hash(&"0123456789abcdef".repeat(4)).unwrap()),
            "a8ae6e6ee929abea3afcfc5258c8ccd6f85273e0d4626d26c7279f3250f77c8e"
        );
    }
    #[test]
    fn window_and_input_are_bounded() {
        let secret = b"12345678901234567890";
        let code = authenticator(secret)
            .build()
            .unwrap()
            .generate(300)
            .to_string();
        assert_eq!(
            verify(
                secret,
                &code,
                jiff::Timestamp::from_second(270).unwrap(),
                -1
            )
            .unwrap(),
            Some(10)
        );
        assert_eq!(
            verify(
                secret,
                &code,
                jiff::Timestamp::from_second(330).unwrap(),
                -1
            )
            .unwrap(),
            Some(10)
        );
        assert!(
            verify(
                secret,
                &code,
                jiff::Timestamp::from_second(240).unwrap(),
                -1
            )
            .unwrap()
            .is_none()
        );
        assert!(
            verify(
                secret,
                &code,
                jiff::Timestamp::from_second(360).unwrap(),
                -1
            )
            .unwrap()
            .is_none()
        );
        assert!(
            verify(
                secret,
                &code,
                jiff::Timestamp::from_second(270).unwrap(),
                10
            )
            .unwrap()
            .is_none()
        );
        assert!(
            verify(secret, &code, jiff::Timestamp::from_second(-1).unwrap(), -1)
                .unwrap()
                .is_none()
        );
        for value in ["", "12345", "1234567", "１２３４５６", " 287082", "+12345"] {
            assert!(
                verify(secret, value, jiff::Timestamp::from_second(59).unwrap(), -1)
                    .unwrap()
                    .is_none()
            );
        }
    }
    #[test]
    fn provisioning_round_trips_the_secret_and_configuration() {
        let secret = totp_rs::Secret::from(b"12345678901234567890".as_slice());
        let server = Uuid::new_v4();
        let user = "Ján + test@example.com";
        let (encoded, uri, qr) = provisioning(secret.as_bytes(), user, server).unwrap();
        let parsed = totp_rs::Totp::from_url(&uri).unwrap();
        assert_eq!(parsed.secret().as_bytes(), secret.as_bytes());
        assert_eq!(parsed.secret().to_base32(), encoded);
        assert_eq!(parsed.algorithm(), Algorithm::SHA1);
        assert_eq!(parsed.digits(), 6);
        assert_eq!(parsed.step(), 30);
        assert_eq!(parsed.account_name(), user);
        let issuer = format!("kompress {}", &server.to_string()[..8]);
        assert_eq!(parsed.issuer(), Some(issuer.as_str()));
        assert!(
            data_encoding::BASE64
                .decode(qr.as_bytes())
                .unwrap()
                .starts_with(b"\x89PNG\r\n\x1a\n")
        );
        let code = parsed.generate(59).to_string();
        assert_eq!(
            verify(
                secret.as_bytes(),
                &code,
                jiff::Timestamp::from_second(59).unwrap(),
                -1
            )
            .unwrap(),
            Some(1)
        );
        assert!(
            verify(
                secret.as_bytes(),
                &code,
                jiff::Timestamp::from_second(59).unwrap(),
                1
            )
            .unwrap()
            .is_none()
        );
    }
    #[test]
    fn provisioning_accepts_usernames_with_colons() {
        let secret = b"12345678901234567890";
        for (user, label) in [
            ("john:work", "john - work"),
            ("Ján:work:team@example.com", "Ján - work - team@example.com"),
            ("john%3Awork", "john%3Awork"),
        ] {
            let (encoded, uri, qr) = provisioning(secret, user, Uuid::new_v4()).unwrap();
            let parsed = totp_rs::Totp::from_url(&uri).unwrap();
            assert_eq!(parsed.account_name(), label);
            assert_eq!(parsed.secret().as_bytes(), secret);
            assert_eq!(parsed.secret().to_base32(), encoded);
            assert!(
                data_encoding::BASE64
                    .decode(qr.as_bytes())
                    .unwrap()
                    .starts_with(b"\x89PNG\r\n\x1a\n")
            );
            assert_eq!(
                verify(
                    secret,
                    &parsed.generate(59).to_string(),
                    jiff::Timestamp::from_second(59).unwrap(),
                    -1
                )
                .unwrap(),
                Some(1)
            );
        }
    }
    #[test]
    fn encryption_binds_the_account_and_rejects_tampering() {
        let key =
            aead::LessSafeKey::new(aead::UnboundKey::new(&aead::AES_256_GCM, &[7; 32]).unwrap());
        let user = Uuid::new_v4();
        let mut encrypted = seal(&key, user, b"test secret").unwrap();
        assert_eq!(open(&key, user, &encrypted).unwrap(), b"test secret");
        assert!(open(&key, Uuid::new_v4(), &encrypted).is_err());
        encrypted[13] ^= 1;
        assert!(open(&key, user, &encrypted).is_err());
    }
    #[test]
    fn backup_codes_are_unique_and_normalized() {
        let (codes, hashes) = recovery_codes().unwrap();
        assert_eq!(codes.len(), 10);
        assert_eq!(
            hashes
                .iter()
                .collect::<std::collections::HashSet<_>>()
                .len(),
            10
        );
        for (code, hash) in codes.iter().zip(hashes) {
            assert_eq!(recovery_hash(&code.to_lowercase()), Some(hash));
        }
        assert!(recovery_hash("123456").is_none());
    }
}
