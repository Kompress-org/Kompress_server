use std::sync::Arc;
use common::proto::komp_ac::passkeys::{*, passkeys_server::Passkeys as PasskeysRpc};
use tonic::{Request, Response, Status};
use crate::auth::{identity::rate_limit, middleware::authenticate};
use super::{Passkeys, proofs::Binding};

pub struct PasskeysService(pub Arc<Passkeys>);

#[tonic::async_trait]
impl PasskeysRpc for PasskeysService {
    async fn begin_login(&self, request: Request<BeginLoginRequest>) -> Result<Response<PasskeyChallenge>, Status> {
        rate_limit::check_login(&request)?;
        Ok(Response::new(self.0.begin_login(request.into_inner()).await?))
    }

    async fn begin_registration(&self, mut request: Request<BeginRegistrationRequest>) -> Result<Response<PasskeyChallenge>, Status> {
        rate_limit::check_registration(&request)?;
        authenticate(&self.0.pool, &mut request).await?;
        Ok(Response::new(self.0.begin_registration(request).await?))
    }

    async fn begin_verification(&self, mut request: Request<BeginVerificationRequest>) -> Result<Response<PasskeyChallenge>, Status> {
        rate_limit::check_login(&request)?;
        authenticate(&self.0.pool, &mut request).await?;
        Ok(Response::new(self.0.begin_verification(request).await?))
    }

    async fn finish(&self, mut request: Request<FinishRequest>) -> Result<Response<FinishResponse>, Status> {
        let binding = optional_binding(&self.0, &mut request).await?;
        Ok(Response::new(self.0.finish_request(request.into_inner(), binding).await?))
    }

    async fn cancel(&self, mut request: Request<FlowReference>) -> Result<Response<Empty>, Status> {
        let binding = optional_binding(&self.0, &mut request).await?;
        self.0.cancel(request.into_inner(), binding)?;
        Ok(Response::new(Empty {}))
    }

    async fn list(&self, mut request: Request<Empty>) -> Result<Response<PasskeyList>, Status> {
        authenticate(&self.0.pool, &mut request).await?;
        Ok(Response::new(self.0.list(Binding::from_request(&request)?).await?))
    }

    async fn remove(&self, mut request: Request<RemovePasskeyRequest>) -> Result<Response<Empty>, Status> {
        rate_limit::check_registration(&request)?;
        authenticate(&self.0.pool, &mut request).await?;
        self.0.remove(request).await?;
        Ok(Response::new(Empty {}))
    }
}

async fn optional_binding<T>(service: &Passkeys, request: &mut Request<T>) -> Result<Option<Binding>, Status> {
    if request.metadata().contains_key("authorization") {
        authenticate(&service.pool, request).await?;
        Ok(Some(Binding::from_request(request)?))
    } else { Ok(None) }
}
