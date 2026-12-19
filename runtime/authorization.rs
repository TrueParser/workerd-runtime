use std::collections::BTreeMap;
use std::io::Read;
use std::net::IpAddr;
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;
use tokio::time::Instant;
use tokio::time::sleep_until;
use tokio::time::timeout;
use tokio::time::timeout_at;

use crate::Error;
use crate::Result;
use crate::http::Http;
use crate::http::Payload;

const WINDOW: Duration = Duration::from_millis(4750);
const INTERVAL: Duration = Duration::from_secs(1);
const REQUEST: Duration = Duration::from_millis(1500);

#[derive(Deserialize)]
struct Policy {
    enabled: bool,
    epoch: String,
}

pub(crate) struct Authorization {
    client: Http,
    url: String,
    token: PathBuf,
    namespace: String,
    name: String,
    epoch: String,
    worker: String,
    worker_epoch: String,
}

fn unavailable() -> Error {
    Error::Config("Worker authorization unavailable".into())
}

fn required(name: &str) -> Result<String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.is_empty())
        .ok_or_else(unavailable)
}

impl Authorization {
    pub(crate) fn from_environment() -> Result<Option<Self>> {
        match std::env::var_os("WORKERD_CLUSTER_AUTHORIZATION") {
            None => return Ok(None),
            Some(value) if value == "required" => {}
            Some(_) => return Err(unavailable()),
        }
        let address: IpAddr = required("KUBERNETES_SERVICE_HOST")?
            .parse()
            .map_err(|_| unavailable())?;
        let namespace = required("POOL_NAMESPACE")?;
        let name = required("POOL_NAME")?;
        if [&namespace, &name].iter().any(|value| {
            value.len() > 253
                || !value.bytes().all(|byte| {
                    byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"-.".contains(&byte)
                })
        }) {
            return Err(unavailable());
        }
        let policies: BTreeMap<String, Policy> =
            serde_json::from_str(&required("WORKER_POLICY")?).map_err(|_| unavailable())?;
        if policies.len() != 1 {
            return Err(unavailable());
        }
        let Some((worker, policy)) = policies.into_iter().next() else {
            return Err(unavailable());
        };
        if !policy.enabled || worker.parse::<u64>().ok().is_none_or(|id| id == 0) {
            return Err(unavailable());
        }
        let ca = std::fs::read("/dispatcher/authority/ca.crt").map_err(|_| unavailable())?;
        let client = Http::with_ca(&ca).map_err(|_| unavailable())?;
        let host = match address {
            IpAddr::V4(ip) => ip.to_string(),
            IpAddr::V6(ip) => format!("[{ip}]"),
        };
        Ok(Some(Self {
            client,
            url: format!(
                "https://{host}:443/apis/apps/v1/namespaces/{namespace}/deployments/{name}"
            ),
            token: "/dispatcher/authority/token".into(),
            namespace,
            name,
            epoch: required("POOL_EPOCH")?,
            worker,
            worker_epoch: policy.epoch,
        }))
    }

    fn accepts(&self, body: &[u8]) -> bool {
        let Ok(document) = serde_json::from_slice::<serde_json::Value>(body) else {
            return false;
        };
        let metadata = &document["metadata"];
        metadata["namespace"].as_str() == Some(&self.namespace)
            && metadata["name"].as_str() == Some(&self.name)
            && metadata["deletionTimestamp"].is_null()
            && metadata["annotations"]["wiresocket.com/authorization"].as_str() == Some(&self.epoch)
            && metadata["annotations"][format!("wiresocket.com/worker-{}", self.worker)].as_str()
                == Some(&self.worker_epoch)
            && !self.epoch.is_empty()
            && !self.worker_epoch.is_empty()
    }

    async fn probe(&self) -> Result<Instant> {
        let started = Instant::now();
        let mut token = String::new();
        std::fs::File::open(&self.token)
            .map_err(|_| unavailable())?
            .take(8193)
            .read_to_string(&mut token)
            .map_err(|_| unavailable())?;
        if token.trim().is_empty() || token.len() > 8192 {
            return Err(unavailable());
        }
        let response = timeout(
            REQUEST,
            self.client.send(
                "GET".into(),
                self.url.clone(),
                vec![
                    "Authorization".into(),
                    format!("Bearer {}", token.trim()),
                    "Accept".into(),
                    "application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1".into(),
                ],
                Payload::Bytes(bytes::Bytes::new()),
                None,
                (REQUEST, REQUEST),
            ),
        )
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())?;
        if response.status != 200 || response.body.len() > 1 << 20 || !self.accepts(&response.body)
        {
            return Err(unavailable());
        }
        let deadline = started + WINDOW;
        if Instant::now() >= deadline {
            return Err(unavailable());
        }
        Ok(deadline)
    }

    pub(crate) async fn initial(&self) -> Result<Instant> {
        self.probe().await
    }

    pub(crate) async fn maintain(&self, mut deadline: Instant) -> String {
        loop {
            let next = Instant::now() + INTERVAL;
            let attempt = timeout_at(deadline, async {
                sleep_until(next).await;
                self.probe().await
            })
            .await;
            match attempt {
                Ok(Ok(fresh)) => deadline = fresh,
                Ok(Err(_)) => {}
                Err(_) => return "Worker authorization expired".into(),
            }
        }
    }
}

#[cfg(test)]
#[path = "authorization-test.rs"]
mod tests;
