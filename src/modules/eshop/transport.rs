use std::time::Duration;
use reqwest::{Client, Url};
use serde::{de::DeserializeOwned, Serialize};
use tonic::Status;

pub(super) struct Shop { client: Client, endpoint: Url, token: String }

impl Shop {
    pub fn new(endpoint: &str, token: String) -> Result<Self, Status> {
        let mut endpoint = Url::parse(endpoint).map_err(|_| Status::invalid_argument("Invalid shop URL"))?;
        let loopback = matches!(endpoint.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
        if (endpoint.scheme() != "https" && !(endpoint.scheme() == "http" && loopback))
            || !endpoint.username().is_empty() || endpoint.password().is_some()
            || endpoint.query().is_some() || endpoint.fragment().is_some() || endpoint.path() != "/" {
            return Err(Status::invalid_argument("Use the shop HTTPS origin without a path or credentials"));
        }
        if token.len() < 32 { return Err(Status::invalid_argument("Shop token must contain at least 32 characters")); }
        endpoint.set_path("/api/erp/v1/");
        let client = Client::builder().timeout(Duration::from_secs(30)).connect_timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none()).build().map_err(crate::error::internal)?;
        Ok(Self { client, endpoint, token })
    }
    async fn decode<T: DeserializeOwned>(response: reqwest::Response) -> Result<T, Status> {
        let status = response.status();
        if !status.is_success() && status != reqwest::StatusCode::CONFLICT {
            return Err(if matches!(status.as_u16(), 400 | 422) {
                Status::invalid_argument("Shop rejected the data; correct the record before publishing again")
            } else {
                Status::unavailable(format!("Shop returned HTTP {}", status.as_u16()))
            });
        }
        if response.content_length().is_some_and(|length| length > 16 * 1024 * 1024) {
            return Err(Status::resource_exhausted("Shop response is too large"));
        }
        let mut response = response;
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| Status::unavailable("Shop response was interrupted"))? {
            if body.len() + chunk.len() > 16 * 1024 * 1024 { return Err(Status::resource_exhausted("Shop response is too large")); }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&body).map_err(|_| Status::data_loss("Invalid shop response"))
    }
    pub async fn get<T: DeserializeOwned>(&self, path: &str, query: &[(&str, &str)]) -> Result<T, Status> {
        let mut url = self.endpoint.join(path).map_err(crate::error::internal)?;
        url.query_pairs_mut().extend_pairs(query.iter().copied());
        let response = self.client.get(url).bearer_auth(&self.token).send().await
            .map_err(|_| Status::unavailable("Cannot reach the eshop; no cursor has been advanced"))?;
        Self::decode(response).await
    }
    pub async fn post<T: DeserializeOwned>(&self, path: &str, value: &impl Serialize) -> Result<T, Status> {
        let response = self.client.post(self.endpoint.join(path).map_err(crate::error::internal)?)
            .bearer_auth(&self.token).header("content-type", "application/json")
            .body(serde_json::to_vec(value).map_err(crate::error::internal)?).send().await
            .map_err(|_| Status::unavailable("Shop response is unknown; retry the same saved request"))?;
        Self::decode(response).await
    }
    pub async fn image(&self, data: Vec<u8>) -> Result<serde_json::Value, Status> {
        if data.len() > 10 * 1024 * 1024 { return Err(Status::invalid_argument("Image exceeds 10 MB")); }
        let response = self.client.post(self.endpoint.join("images").map_err(crate::error::internal)?)
            .bearer_auth(&self.token).header("content-type", "application/octet-stream").body(data).send().await
            .map_err(|_| Status::unavailable("Image upload failed"))?;
        Self::decode(response).await
    }
}
