use reqwest::{Client, Method, StatusCode, Url};
use serde::de::DeserializeOwned;
use std::time::Duration;
use tonic::Status;
use uuid::Uuid;

use super::model::Stale;

const MAX_RESPONSE: usize = 16 * 1024 * 1024;

pub(super) struct Shop {
    client: Client,
    endpoint: Url,
    token: String,
    instance: Option<String>,
}

/// The answer to a versioned write.
pub(super) enum Reply<T> {
    Done(T),
    /// The record changed since the version we sent; carries its current state.
    Stale(Stale),
}

impl Shop {
    pub fn new(endpoint: &str, token: String) -> Result<Self, Status> {
        let mut endpoint =
            Url::parse(endpoint).map_err(|_| crate::i18n::status(tonic::Code::InvalidArgument, "server-4bb11b30840d"))?;
        let loopback = matches!(
            endpoint.host_str(),
            Some("localhost" | "127.0.0.1" | "[::1]")
        );
        if (endpoint.scheme() != "https" && !(endpoint.scheme() == "http" && loopback))
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
            || endpoint.path() != "/"
        {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-a1b471c725ed",
            ));
        }
        if token.len() < 32 {
            return Err(crate::i18n::status(
                tonic::Code::InvalidArgument,
                "server-4b4b26b68bfb",
            ));
        }
        endpoint.set_path("/api/erp/v2/");
        let client = common::http_client::builder()
            .timeout(Duration::from_secs(30))
            .connect_timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(crate::error::internal)?;
        Ok(Self {
            client,
            endpoint,
            token,
            instance: None,
        })
    }

    /// Every call but the manifest names the shop database it expects.
    pub fn for_instance(mut self, instance: &str) -> Self {
        self.instance = Some(instance.to_string());
        self
    }

    fn request(&self, method: Method, path: &str) -> Result<reqwest::RequestBuilder, Status> {
        let url = self.endpoint.join(path).map_err(crate::error::internal)?;
        let mut request = self.client.request(method, url).bearer_auth(&self.token);
        if let Some(instance) = &self.instance {
            request = request.header("x-shop-instance", instance);
        }
        Ok(request)
    }

    async fn body(response: reqwest::Response) -> Result<(StatusCode, Vec<u8>), Status> {
        let status = response.status();
        let body = common::http_body::read_capped(response, MAX_RESPONSE)
            .await
            .map_err(|error| match error {
                common::http_body::BodyError::TooLarge => {
                    crate::i18n::status(tonic::Code::ResourceExhausted, "server-f14e73776611")
                }
                common::http_body::BodyError::Transport(_) => {
                    crate::i18n::status(tonic::Code::Unavailable, "server-2118c98bf58d")
                }
            })?;
        Ok((status, body))
    }

    /// Shop errors as statuses: a refused request is the record's problem
    /// (invalid argument, with the shop's reason); anything else is the shop's.
    fn failure(status: StatusCode, body: &[u8]) -> Status {
        if matches!(status.as_u16(), 400 | 422) {
            let reason = serde_json::from_slice::<serde_json::Value>(body)
                .ok()
                .and_then(|error| {
                    error["description"]
                        .as_str()
                        .or_else(|| error["error"].as_str())
                        .map(str::to_string)
                })
                .unwrap_or_else(|| "the shop rejected the data".into());
            return crate::i18n::status_args(
                tonic::Code::InvalidArgument,
                "server-template-ed0244168db8",
                &[("detail0", format!("{}", reason))],
            );
        }
        crate::i18n::status_args(
            tonic::Code::Unavailable,
            "server-template-cca6bf188bd3",
            &[("v0", format!("{}", status.as_u16()))],
        )
    }

    fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, Status> {
        serde_json::from_slice(body).map_err(|_| crate::i18n::status(tonic::Code::DataLoss, "server-6e20238701bb"))
    }

    pub async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<T, Status> {
        let response = self
            .request(Method::GET, path)?
            .query(query)
            .send()
            .await
            .map_err(|_| crate::i18n::status(tonic::Code::Unavailable, "server-0af5ce810626"))?;
        let (status, body) = Self::body(response).await?;
        if !status.is_success() {
            return Err(Self::failure(status, &body));
        }
        Self::decode(&body)
    }

    /// A write the shop applies at most once per `key`. `version` guards an
    /// existing record: when it is stale the shop answers with its current state.
    pub async fn write<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        key: Uuid,
        version: Option<i64>,
        body: Option<&serde_json::Value>,
    ) -> Result<Reply<T>, Status> {
        let mut request = self
            .request(method, path)?
            .header("idempotency-key", key.to_string());
        if let Some(version) = version {
            request = request.header("if-match", version.to_string());
        }
        if let Some(body) = body {
            request = request
                .header("content-type", "application/json")
                .body(serde_json::to_vec(body).map_err(crate::error::internal)?);
        }
        let response = request
            .send()
            .await
            .map_err(|_| crate::i18n::status(tonic::Code::Unavailable, "server-73c90c96fc97"))?;
        let (status, body) = Self::body(response).await?;
        if status == StatusCode::CONFLICT {
            return Ok(Reply::Stale(Self::decode(&body)?));
        }
        if !status.is_success() {
            return Err(Self::failure(status, &body));
        }
        Ok(Reply::Done(Self::decode(&body)?))
    }

    pub async fn image(&self, data: Vec<u8>) -> Result<serde_json::Value, Status> {
        if data.len() > 10 * 1024 * 1024 {
            return Err(crate::i18n::status(tonic::Code::InvalidArgument, "server-3e00e5d1e4cf"));
        }
        let response = self
            .request(Method::POST, "images")?
            .header("content-type", "application/octet-stream")
            .body(data)
            .send()
            .await
            .map_err(|_| crate::i18n::status(tonic::Code::Unavailable, "server-3c5479c9819d"))?;
        let (status, body) = Self::body(response).await?;
        if !status.is_success() {
            return Err(Self::failure(status, &body));
        }
        Self::decode(&body)
    }
}
