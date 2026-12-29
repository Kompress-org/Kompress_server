use super::SetupPause;
use futures::future::BoxFuture;
use http::Request;
use std::sync::Arc;
use std::task::{Context, Poll};
use tonic::body::Body;
use tower::{Layer, Service};

#[derive(Clone)]
pub(crate) struct PauseLayer(pub(crate) Arc<SetupPause>);

impl<S> Layer<S> for PauseLayer {
    type Service = Pausable<S>;

    fn layer(&self, inner: S) -> Self::Service {
        Pausable {
            inner,
            pause: self.0.clone(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Pausable<S> {
    inner: S,
    pause: Arc<SetupPause>,
}

pub(super) fn passes(path: &str) -> bool {
    match path {
        // Setups take the exclusive lock themselves.
        "/kompress.table_definition.TableDefinition/ImportProfileBlueprint"
        | "/kompress.table_definition.TableDefinition/CopyProfile" => true,
        // Keep open windows informed, including ones that reconnect.
        "/kompress.tables_data.TablesData/WatchRecordChanges"
        | "/kompress.companies.Companies/WatchCompanyUpdates"
        | "/kompress.eshop.Eshop/WatchSync" => true,
        // Signing in, keeping a session and checking the server stay available.
        "/kompress.auth.AuthService/GetServerIdentity"
        | "/kompress.auth.AuthService/Register"
        | "/kompress.auth.AuthService/Login"
        | "/kompress.auth.AuthService/Logout"
        | "/kompress.auth.AuthService/GetAuthorization"
        | "/kompress.search.SearchHealth/GetHealth" => true,
        _ => {
            path.starts_with("/kompress.auth.TwoFactorAuth/")
                || path.starts_with("/kompress.ssh_auth.SshAuth/")
                || path.starts_with("/kompress.connection_management.ConnectionManagement/")
                || path.starts_with("/grpc.reflection.")
        }
    }
}

impl<S> Service<Request<Body>> for Pausable<S>
where
    S: Service<Request<Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<'static, Result<S::Response, S::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        if passes(request.uri().path()) {
            return Box::pin(self.inner.call(request));
        }
        let next = self.inner.clone();
        let mut ready = std::mem::replace(&mut self.inner, next);
        let pause = self.pause.clone();
        Box::pin(async move {
            let _request = pause.requests.read().await;
            // ExecuteAnalyticsQuery and ExecuteDataset keep streaming on their
            // own connections for at most QUERY_TIMEOUT (30 seconds).
            ready.call(request).await
        })
    }
}
