pub(crate) mod grpc {
    use common::proto::kompress::connect_tables as api;
    use tonic::{Request, Response, Status};

    pub(crate) struct ReviewService {
        pub db: crate::db::DatabaseContext,
        pub indexer: tokio::sync::mpsc::Sender<crate::search::IndexCommand>,
    }

    #[tonic::async_trait]
    impl api::connect_tables_review_server::ConnectTablesReview for ReviewService {
        async fn list_sources(
            &self,
            _: Request<api::SourcesRequest>,
        ) -> Result<Response<api::Sources>, Status> {
            Err(Status::unimplemented(""))
        }
        async fn preview_review(
            &self,
            _: Request<api::ReviewRequest>,
        ) -> Result<Response<api::Review>, Status> {
            Err(Status::unimplemented(""))
        }
        async fn allow_review(
            &self,
            _: Request<api::AllowRequest>,
        ) -> Result<Response<api::Allowed>, Status> {
            Err(Status::unimplemented(""))
        }
        async fn reopen_row(
            &self,
            _: Request<api::ReopenRowRequest>,
        ) -> Result<Response<api::ReopenRowResponse>, Status> {
            Err(Status::unimplemented(""))
        }
    }
}
