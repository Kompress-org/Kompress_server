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
        assert_eq!(
            error.metadata().get("kompress-message-key").unwrap(),
            "server-error-setup-not-started"
        );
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
        "/kompress.ssh_auth.SshAuth/BeginLogin",
        "/kompress.connection_management.ConnectionManagement/TouchSession",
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

#[tokio::test]
async fn record_stream_starts_with_the_current_pause_and_resyncs_afterwards() {
    use crate::tables_data::record_sync::pause_message;
    use common::proto::kompress::tables_data::{
        RecordChangeKind::{Paused, Resync},
        record_timestamp,
    };

    let pause = SetupPause::default();
    let session = Uuid::from_u128(1);
    let other = Uuid::from_u128(2);
    let mut open = pause.subscribe();
    let first = pause_message(open.borrow_and_update().clone(), Some(other), None).unwrap();
    assert_eq!(first.kind(), Resync);
    let working = pause
        .begin(StartedBy {
            administrator: Some("Alice".into()),
            session: Some(session),
        })
        .await
        .unwrap();
    open.changed().await.unwrap();
    let current = open.borrow().clone();
    let event = pause_message(current.clone(), Some(other), Some(Resync)).unwrap();
    assert_eq!(event.kind(), Paused);
    let reconnected = pause_message(pause.subscribe().borrow().clone(), Some(other), None).unwrap();
    assert_eq!(reconnected, event);
    let info = event.pause.unwrap();
    assert_eq!(info.administrator.as_deref(), Some("Alice"));
    assert_eq!(
        info.since,
        Some(record_timestamp(current.as_ref().unwrap().since))
    );
    assert!(pause_message(current.clone(), Some(session), Some(Resync)).is_none());
    for previous in [None, Some(Paused)] {
        assert_eq!(
            pause_message(current.clone(), Some(session), previous)
                .unwrap()
                .kind(),
            Resync
        );
    }
    drop(working);
    open.changed().await.unwrap();
    assert_eq!(
        pause_message(open.borrow().clone(), Some(other), Some(Paused))
            .unwrap()
            .kind(),
        Resync
    );
    let _working = pause.begin(StartedBy::default()).await.unwrap();
    assert_eq!(
        pause_message(open.borrow().clone(), None, None)
            .unwrap()
            .kind(),
        Paused
    );
}

#[tokio::test]
async fn a_window_without_a_profile_receives_the_pause_and_must_reauthenticate() {
    use crate::auth::jwt::Claims;
    use crate::connection_management::SessionId;
    use crate::tables_data::record_sync::watch;
    use common::proto::kompress::tables_data::{
        RecordChangeKind::{Paused, Resync},
        WatchRecordChangesRequest,
    };
    use tokio_stream::StreamExt;

    let db = crate::db::DatabaseContext::new(
        sqlx::PgPool::connect_lazy("postgres://localhost/pause_test").unwrap(),
    );
    let window = |session| {
        let mut request = tonic::Request::new(WatchRecordChangesRequest::default());
        request.extensions_mut().insert(Claims {
            sub: Uuid::nil(),
            exp: 0,
            iat: 0,
            epoch: 0,
        });
        request.extensions_mut().insert(SessionId(session));
        request
    };
    let admin = Uuid::from_u128(1);
    let other = Uuid::from_u128(2);
    let mut open = watch(&db, window(other)).await.unwrap();
    assert_eq!(open.next().await.unwrap().unwrap().kind(), Resync);
    let working = db
        .setup_pause
        .begin(StartedBy {
            session: Some(admin),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(open.next().await.unwrap().unwrap().kind(), Paused);
    let mut reconnected = watch(&db, window(other)).await.unwrap();
    assert_eq!(reconnected.next().await.unwrap().unwrap().kind(), Paused);
    let mut own = watch(&db, window(admin)).await.unwrap();
    assert_eq!(own.next().await.unwrap().unwrap().kind(), Resync);
    drop(working);
    // No bearer token. No resync may pass until the session is verified again.
    assert_eq!(
        open.next().await.unwrap().unwrap_err().code(),
        tonic::Code::Unauthenticated
    );
}

#[tokio::test(start_paused = true)]
async fn abandoned_work_keeps_cancelling_but_releases_the_pause_after_a_minute() {
    let pause = SetupPause::default();
    let working = pause.begin(StartedBy::default()).await.unwrap();
    let (release, wait) = oneshot::channel();
    let (finished, mut done) = oneshot::channel();
    working.cancel_in_background(async move {
        wait.await.unwrap();
        finished.send(()).unwrap();
    });
    drop(working);
    advance(Duration::from_secs(59)).await;
    assert!(pause.current.borrow().is_some());
    assert!(pause.requests.try_read().is_err());
    advance(Duration::from_secs(1)).await;
    drop(
        tokio::time::timeout(Duration::from_millis(10), pause.step())
            .await
            .unwrap(),
    );
    resumed(&pause);
    assert!(poll!(&mut done).is_pending());
    release.send(()).unwrap();
    done.await.unwrap();
}

#[tokio::test]
async fn invalid_input_does_not_queue_for_setup_or_announce_a_pause() {
    use crate::table_definition::{copy_profile, import_profile_blueprint};
    use common::proto::kompress::table_definition::{
        CopyProfileRequest, ImportProfileBlueprintRequest,
    };
    let db = crate::db::DatabaseContext::new(
        sqlx::PgPool::connect_lazy("postgres://localhost/pause_test").unwrap(),
    );
    let background = db.on(db.pool().clone());
    let working = db.setup_pause.begin(StartedBy::default()).await.unwrap();
    let notice = background.setup_pause.subscribe();
    assert!(notice.borrow().is_some());
    let copy = CopyProfileRequest {
        source_profile_name: "first".into(),
        target_profile_name: "first".into(),
        ..Default::default()
    };
    let mut invalid_copy = Box::pin(copy_profile(&db, copy));
    assert!(
        matches!(poll!(&mut invalid_copy), Poll::Ready(Err(error)) if error.code() == tonic::Code::InvalidArgument)
    );
    drop(working);
    let notice = db.setup_pause.subscribe();
    let mut invalid_import = Box::pin(import_profile_blueprint(
        &db,
        ImportProfileBlueprintRequest::default(),
        Uuid::nil(),
    ));
    assert!(
        matches!(poll!(&mut invalid_import), Poll::Ready(Err(error)) if error.code() == tonic::Code::InvalidArgument)
    );
    assert!(!notice.has_changed().unwrap());
    resumed(&db.setup_pause);
}
