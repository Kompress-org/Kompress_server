use super::*;
use futures::{future::BoxFuture, poll};
use http::Request;
use std::convert::Infallible;
use std::task::{Context, Poll};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, advance};
use tonic::body::Body;
use tower::{Layer, Service};

#[derive(Clone)]
struct Handler(mpsc::UnboundedSender<(String, oneshot::Sender<()>)>);

impl Service<Request<Body>> for Handler {
    type Response = ();
    type Error = Infallible;
    type Future = BoxFuture<'static, Result<(), Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let (finish, done) = oneshot::channel();
        self.0.send((request.uri().path().into(), finish)).unwrap();
        Box::pin(async move {
            done.await.unwrap();
            Ok(())
        })
    }
}

fn request(path: &str) -> Request<Body> {
    Request::builder().uri(path).body(Body::empty()).unwrap()
}

#[tokio::test]
async fn requests_finish_then_wait_in_order_before_reaching_the_service() {
    let pause = Arc::new(SetupPause::default());
    let (called, mut calls) = mpsc::unbounded_channel();
    let mut service = PauseLayer(pause.clone()).layer(Handler(called));
    let mut running = service.call(request("/running"));
    assert!(poll!(&mut running).is_pending());
    let (_, finish) = calls.try_recv().unwrap();
    let mut setup = Box::pin(pause.begin(StartedBy::default()));
    assert!(poll!(&mut setup).is_pending());
    let mut first = service.call(request("/first"));
    let mut second = service.call(request("/second"));
    assert!(poll!(&mut first).is_pending());
    assert!(poll!(&mut second).is_pending());
    assert!(calls.is_empty());

    finish.send(()).unwrap();
    running.await.unwrap();
    let working = setup.await.unwrap();
    assert!(poll!(&mut first).is_pending());
    assert!(poll!(&mut second).is_pending());
    assert!(calls.is_empty());
    let mut login = service.call(request("/kompress.auth.AuthService/Login"));
    assert!(poll!(&mut login).is_pending());
    calls.try_recv().unwrap().1.send(()).unwrap();
    login.await.unwrap();

    drop(working);
    assert!(poll!(&mut first).is_pending());
    assert!(poll!(&mut second).is_pending());
    for name in ["/first", "/second"] {
        let (path, finish) = calls.try_recv().unwrap();
        assert_eq!(path, name);
        finish.send(()).unwrap();
    }
    first.await.unwrap();
    second.await.unwrap();
}

fn resumed(pause: &SetupPause) {
    assert!(pause.current.borrow().is_none());
    assert!(pause.setups.try_lock().is_ok());
    assert!(pause.requests.try_read().is_ok());
    assert!(pause.steps.try_read().is_ok());
}

#[tokio::test]
async fn success_failure_cancellation_and_panic_release_the_pause() {
    let pause = SetupPause::default();
    for result in [Ok(()), Err(())] {
        let completed = async {
            let _working = pause.begin(StartedBy::default()).await.unwrap();
            assert!(pause.current.borrow().is_some());
            result
        }
        .await;
        assert_eq!(completed, result);
        resumed(&pause);
    }
    let step = pause.step().await;
    let mut waiting = Box::pin(pause.begin(StartedBy::default()));
    assert!(poll!(&mut waiting).is_pending());
    assert!(pause.current.borrow().is_some());
    drop(waiting);
    resumed(&pause);
    drop(step);

    let mut running = Box::pin(async {
        let _working = pause.begin(StartedBy::default()).await.unwrap();
        std::future::pending::<()>().await;
    });
    assert!(poll!(&mut running).is_pending());
    assert!(pause.steps.try_read().is_err());
    drop(running);
    resumed(&pause);

    let working = pause.begin(StartedBy::default()).await.unwrap();
    let last = working.clone();
    drop(working);
    assert!(pause.requests.try_read().is_err());
    let failure = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _working = last;
        std::panic::resume_unwind(Box::new("setup failed"));
    }));
    assert!(failure.is_err());
    resumed(&pause);
}

#[tokio::test(start_paused = true)]
async fn a_request_can_finish_its_background_step_while_setup_waits() {
    let pause = SetupPause::default();
    let request = pause.requests.read().await;
    let mut setup = Box::pin(pause.begin(StartedBy::default()));
    assert!(poll!(&mut setup).is_pending());
    let step = pause.steps.try_read().unwrap();
    drop(request);
    assert!(poll!(&mut setup).is_pending());
    drop(step);
    let working = setup.await.unwrap();
    assert!(pause.steps.try_read().is_err());
    drop(working);
    resumed(&pause);
}

#[tokio::test(start_paused = true)]
async fn unfinished_work_has_one_start_deadline_then_requests_resume() {
    let pause = SetupPause::default();
    for finish_request in [false, true] {
        let request = pause.requests.read().await;
        let step = pause.step().await;
        let start = Instant::now();
        let mut setup = Box::pin(pause.begin(StartedBy::default()));
        assert!(poll!(&mut setup).is_pending());
        let mut queued = Box::pin(pause.requests.read());
        assert!(poll!(&mut queued).is_pending());
        advance(START_WAIT / 2).await;
        if finish_request {
            drop(request);
        }
        assert!(poll!(&mut setup).is_pending());
        let error = setup.await.err().unwrap();
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        assert!((START_WAIT..START_WAIT + Duration::from_secs(1)).contains(&start.elapsed()));
        assert!(poll!(&mut queued).is_ready());
        drop(step);
        resumed(&pause);
    }
}

#[tokio::test(start_paused = true)]
async fn waiting_for_another_setup_does_not_spend_the_start_deadline() {
    let pause = SetupPause::default();
    let first = pause.begin(StartedBy::default()).await.unwrap();
    let mut second = Box::pin(pause.begin(StartedBy::default()));
    assert!(poll!(&mut second).is_pending());
    advance(START_WAIT * 3).await;
    assert!(poll!(&mut second).is_pending());
    drop(first);
    drop(second.await.unwrap());
    resumed(&pause);
}

#[test]
fn only_setup_notices_sign_in_sessions_and_health_pass() {
    for path in [
        "/kompress.table_definition.TableDefinition/ImportProfileBlueprint",
        "/kompress.table_definition.TableDefinition/CopyProfile",
        "/kompress.tables_data.TablesData/WatchRecordChanges",
        "/kompress.companies.Companies/WatchCompanyUpdates",
        "/kompress.eshop.Eshop/WatchSync",
        "/kompress.auth.AuthService/GetServerIdentity",
        "/kompress.auth.AuthService/Register",
        "/kompress.auth.AuthService/Login",
        "/kompress.auth.AuthService/Logout",
        "/kompress.auth.AuthService/GetAuthorization",
        "/kompress.auth.TwoFactorAuth/BeginSetup",
        "/kompress.ssh_auth.SshAuth/Verify",
        "/kompress.connection_management.ConnectionManagement/Heartbeat",
        "/kompress.search.SearchHealth/GetHealth",
        "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
    ] {
        assert!(layer::passes(path), "{path}");
    }
    for path in [
        "/kompress.auth.AuthService/SetTimezone",
        "/kompress.auth.AuthService/LoginAgain",
        "/kompress.table_definition.TableDefinition/PlanProfileBlueprintImport",
        "/kompress.tables_data.TablesData/GetTableData",
        "/kompress.future.Future/Unknown",
    ] {
        assert!(!layer::passes(path), "{path}");
    }
}
