use data_encoding::{BASE32_NOPAD, HEXLOWER};
use ring::{
    aead, hmac,
    rand::{SecureRandom, SystemRandom},
};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tonic::Status;
use uuid::Uuid;

pub fn random<const N: usize>() -> Result<[u8; N], Status> {
    let mut bytes = [0; N];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| crate::error::internal("Secure randomness unavailable"))?;
    Ok(bytes)
}

pub fn encryption_key() -> Result<aead::LessSafeKey, Status> {
    let value = std::env::var("ERP_TOTP_ENCRYPTION_KEY").map_err(|_| {
        Status::failed_precondition(
            "The server must configure ERP_TOTP_ENCRYPTION_KEY before authenticator setup",
        )
    })?;
    let bytes = HEXLOWER.decode(value.as_bytes()).map_err(|_| {
        Status::failed_precondition(
            "ERP_TOTP_ENCRYPTION_KEY must contain 64 lowercase hexadecimal characters",
        )
    })?;
    let key = aead::UnboundKey::new(&aead::AES_256_GCM, &bytes).map_err(|_| {
        Status::failed_precondition("ERP_TOTP_ENCRYPTION_KEY must contain 32 random bytes")
    })?;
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

fn code(secret: &[u8], step: i64) -> String {
    let signed = hmac::sign(
        &hmac::Key::new(hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, secret),
        &(step as u64).to_be_bytes(),
    );
    let bytes = signed.as_ref();
    let offset = (bytes[19] & 0x0f) as usize;
    let value = u32::from_be_bytes(bytes[offset..offset + 4].try_into().unwrap()) & 0x7fff_ffff;
    format!("{:06}", value % 1_000_000)
}

pub fn verify(secret: &[u8], supplied: &str, now: i64, last_step: i64) -> Option<i64> {
    if supplied.len() != 6 || !supplied.bytes().all(|b| b.is_ascii_digit()) || now < 0 {
        return None;
    }
    let step = now / 30;
    let mut matched = None;
    for candidate in [step + 1, step, step - 1] {
        let expected = code(secret, candidate);
        if candidate >= 0
            && candidate > last_step
            && bool::from(expected.as_bytes().ct_eq(supplied.as_bytes()))
            && matched.is_none()
        {
            matched = Some(candidate);
        }
    }
    matched
}

pub fn token() -> Result<String, Status> {
    Ok(HEXLOWER.encode(&random::<32>()?))
}
pub fn token_hash(value: &str) -> Result<Vec<u8>, Status> {
    if value.len() != 64 || HEXLOWER.decode(value.as_bytes()).is_err() {
        return Err(Status::unauthenticated(
            "Verification expired or invalid; sign in again",
        ));
    }
    Ok(Sha256::digest(value.as_bytes()).to_vec())
}
pub fn recovery_hash(value: &str) -> Option<Vec<u8>> {
    let canonical = value.replace('-', "").to_ascii_uppercase();
    if canonical.len() != 32 || !canonical.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(Sha256::digest(canonical.as_bytes()).to_vec())
}
pub fn recovery_codes() -> Result<(Vec<String>, Vec<Vec<u8>>), Status> {
    let mut codes = Vec::new();
    let mut hashes = Vec::new();
    for _ in 0..10 {
        let raw = HEXLOWER.encode(&random::<16>()?).to_ascii_uppercase();
        hashes.push(recovery_hash(&raw).unwrap());
        codes.push(
            raw.as_bytes()
                .chunks(8)
                .map(|v| std::str::from_utf8(v).unwrap())
                .collect::<Vec<_>>()
                .join("-"),
        );
    }
    Ok((codes, hashes))
}
fn escape(value: &str) -> String {
    value
        .bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}
pub fn provisioning(
    secret: &[u8],
    user: &str,
    server: Uuid,
) -> Result<(String, String, String), Status> {
    let secret = BASE32_NOPAD.encode(secret);
    let issuer = escape(&format!("komp_ac {}", &server.to_string()[..8]));
    let uri = format!(
        "otpauth://totp/{issuer}:{}?secret={secret}&issuer={issuer}&algorithm=SHA1&digits=6&period=30",
        escape(user)
    );
    let qr = qrcodegen::QrCode::encode_text(&uri, qrcodegen::QrCodeEcc::Medium)
        .map_err(crate::error::internal)?;
    let size = qr.size();
    let mut path = String::new();
    for y in 0..size {
        for x in 0..size {
            if qr.get_module(x, y) {
                path.push_str(&format!("M{},{}h1v1h-1z ", x + 4, y + 4));
            }
        }
    }
    let svg = format!(
        "<svg xmlns=\"http://www.w3.org/2000/svg\" viewBox=\"0 0 {0} {0}\" shape-rendering=\"crispEdges\"><rect width=\"100%\" height=\"100%\" fill=\"white\"/><path d=\"{path}\" fill=\"black\"/></svg>",
        size + 8
    );
    Ok((secret, uri, svg))
}

#[cfg(test)]
pub(super) fn current_code(secret: &[u8]) -> String { code(secret, crate::connection_management::sessions::now() / 30) }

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
            assert_eq!(code(b"12345678901234567890", time / 30), expected);
            assert_eq!(
                verify(b"12345678901234567890", expected, time, -1),
                Some(time / 30)
            );
            assert!(verify(b"12345678901234567890", expected, time, time / 30).is_none());
        }
    }
    #[test]
    fn window_and_input_are_bounded() {
        let secret = b"12345678901234567890";
        assert_eq!(verify(secret, &code(secret, 10), 330, -1), Some(10));
        assert!(verify(secret, &code(secret, 10), 360, -1).is_none());
        for value in ["", "12345", "1234567", "１２３４５６", " 287082"] {
            assert!(verify(secret, value, 59, -1).is_none());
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
