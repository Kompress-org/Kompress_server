use tonic::Status;
use uuid::Uuid;
use webauthn_rs::prelude::{Url, Webauthn, WebauthnBuilder};

/// Each installation has its own relying-party namespace. The native client
/// hosts the authenticator page on its own loopback interface for one ceremony.
pub struct Config {
    pub origin: Url,
    pub rp_id: String,
}

impl Config {
    pub fn for_server(server: Uuid) -> Result<Self, Status> {
        if server.is_nil() { return Err(Status::failed_precondition("Server identity is missing")); }
        let rp_id = format!("{}.localhost", server.simple());
        let origin = Url::parse(&format!("http://{rp_id}")).map_err(crate::error::internal)?;
        Ok(Self { rp_id, origin })
    }

    pub fn webauthn(&self) -> Result<Webauthn, Status> {
        WebauthnBuilder::new(&self.rp_id, &self.origin)
            .map_err(crate::error::internal)?
            .rp_name("Komp ERP")
            .timeout(super::flows::LIFETIME)
            .allow_any_port(true)
            .build().map_err(crate::error::internal)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn each_server_has_a_separate_fixed_relying_party() {
        let id = Uuid::new_v4();
        let config = Config::for_server(id).unwrap();
        assert_eq!(config.rp_id, Config::for_server(id).unwrap().rp_id);
        assert_ne!(config.rp_id, Config::for_server(Uuid::new_v4()).unwrap().rp_id);
        assert!(config.webauthn().is_ok());
        assert!(Config::for_server(Uuid::nil()).is_err());
    }
}
