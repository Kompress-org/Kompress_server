use super::{SshAuth, flows::Binding, service::binding};
use crate::auth::{identity::rate_limit, middleware::authenticate_for_setup as authenticate};
use common::proto::kompress::{
    common::Empty,
    ssh_auth::{ssh_auth_server::SshAuth as Rpc, *},
};
use std::sync::Arc;
use tonic::{Request, Response, Status};
pub struct SshAuthService(pub Arc<SshAuth>);
#[tonic::async_trait]
impl Rpc for SshAuthService {
    async fn begin_login(
        &self,
        mut request: Request<BeginLoginRequest>,
    ) -> Result<Response<Challenge>, Status> {
        rate_limit::check_login(&request)?;
        let purpose = Purpose::try_from(request.get_ref().purpose).map_err(|_| {
            crate::i18n::status(tonic::Code::InvalidArgument, "server-02c7c18ad770")
        })?;
        if purpose == Purpose::Verify {
            authenticate(&self.0.pool, &mut request).await?;
            return Ok(Response::new(self.0.begin_verification(request).await?));
        }
        if purpose != Purpose::Login {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-c86aefda95e3",
            ));
        }
        Ok(Response::new(
            self.0.begin_login(request.into_inner()).await?,
        ))
    }
    async fn begin_registration(
        &self,
        mut request: Request<BeginRegistrationRequest>,
    ) -> Result<Response<Challenge>, Status> {
        rate_limit::check_registration(&request)?;
        authenticate(&self.0.pool, &mut request).await?;
        Ok(Response::new(self.0.begin_registration(request).await?))
    }
    async fn finish(
        &self,
        mut request: Request<FinishRequest>,
    ) -> Result<Response<FinishResponse>, Status> {
        rate_limit::check_login(&request)?;
        let binding = optional_binding(&self.0, &mut request).await?;
        Ok(Response::new(
            self.0.finish(request.into_inner(), binding).await?,
        ))
    }
    async fn cancel(&self, mut request: Request<CancelRequest>) -> Result<Response<Empty>, Status> {
        let binding = optional_binding(&self.0, &mut request).await?;
        self.0.cancel(&request.get_ref().id, binding)?;
        Ok(Response::new(Empty {}))
    }
    async fn list(
        &self,
        mut request: Request<ListKeysRequest>,
    ) -> Result<Response<KeyList>, Status> {
        authenticate(&self.0.pool, &mut request).await?;
        Ok(Response::new(self.0.list(request).await?))
    }
    async fn remove(
        &self,
        mut request: Request<RemoveKeyRequest>,
    ) -> Result<Response<RemoveKeyResponse>, Status> {
        rate_limit::check_registration(&request)?;
        authenticate(&self.0.pool, &mut request).await?;
        Ok(Response::new(self.0.remove(request).await?))
    }
}
async fn optional_binding<T>(
    service: &SshAuth,
    request: &mut Request<T>,
) -> Result<Option<Binding>, Status> {
    if request.metadata().contains_key("authorization") {
        authenticate(&service.pool, request).await?;
        Ok(Some(binding(request)?))
    } else {
        Ok(None)
    }
}
