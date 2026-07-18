use phonenumber::Mode;
use tonic::Status;

pub fn normalize_phone_number(value: &str) -> Result<String, Status> {
    let number = phonenumber::parse(None, value).map_err(|_| {
        Status::invalid_argument(
            "Invalid phone number; provide an international number with a country calling code",
        )
    })?;

    if !phonenumber::is_valid(&number) {
        return Err(Status::invalid_argument("Invalid phone number"));
    }
    if number.extension().is_some() {
        return Err(Status::invalid_argument(
            "Phone number extensions are not supported",
        ));
    }

    Ok(phonenumber::format(&number).mode(Mode::E164).to_string())
}

#[cfg(test)]
mod tests {
    use super::normalize_phone_number;

    #[test]
    fn normalizes_international_phone_number_to_e164() {
        assert_eq!(
            normalize_phone_number("+421 900 123 456").unwrap(),
            "+421900123456"
        );
    }

    #[test]
    fn rejects_phone_number_without_country_calling_code() {
        assert!(normalize_phone_number("0900 123 456").is_err());
    }

    #[test]
    fn rejects_invalid_phone_number() {
        assert!(normalize_phone_number("+421 1").is_err());
    }
}
