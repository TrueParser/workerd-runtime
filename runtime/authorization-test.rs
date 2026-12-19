use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use super::*;
use crate::fake_http::Answer;
use crate::fake_http::Server;
use crate::fake_http::reply;

const METADATA: &str = r#"{"metadata":{"namespace":"tenant","name":"pool","annotations":{"wiresocket.com/authorization":"pool-epoch","wiresocket.com/worker-7":"worker-epoch"}}}"#;
static FILE_ID: AtomicUsize = AtomicUsize::new(0);

struct Fixture(Authorization);

impl Fixture {
    fn new(server: &Server) -> Self {
        let token = std::env::temp_dir().join(format!(
            "workerd-authorization-{}-{}",
            std::process::id(),
            FILE_ID.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::write(&token, "fixture-token").unwrap();
        Self(Authorization {
            client: Http::new().unwrap(),
            url: format!("http://{}/metadata", server.host),
            token,
            namespace: "tenant".into(),
            name: "pool".into(),
            epoch: "pool-epoch".into(),
            worker: "7".into(),
            worker_epoch: "worker-epoch".into(),
        })
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_file(&self.0.token).unwrap();
    }
}

fn run(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(test);
}

#[test]
fn identity_requires_both_current_epochs_and_no_deletion() {
    run(async {
        let server = Server::serving(|_, _| reply(200, METADATA)).await;
        let fixture = Fixture::new(&server);
        assert!(fixture.0.accepts(METADATA.as_bytes()));
        for (from, to) in [
            ("tenant", "other"),
            ("\"name\":\"pool\"", "\"name\":\"other\""),
            ("pool-epoch", "revoked"),
            ("worker-epoch", "revoked"),
            ("worker-7", "worker-8"),
            (
                "\"namespace\":",
                "\"deletionTimestamp\":\"now\",\"namespace\":",
            ),
        ] {
            assert!(!fixture.0.accepts(METADATA.replace(from, to).as_bytes()));
        }
        assert!(!fixture.0.accepts(b"invalid"));
        assert!(!fixture.0.accepts(b"{}"));
    });
}

#[test]
fn startup_refuses_missing_authority_and_redirects() {
    run(async {
        for status in [301, 403, 404, 500] {
            let server = Server::serving(move |_, _| reply(status, METADATA)).await;
            let fixture = Fixture::new(&server);
            assert!(fixture.0.initial().await.is_err());
            assert_eq!(server.requests(), 1);
        }
        let server = Server::serving(|_, _| reply(200, "{}")).await;
        assert!(Fixture::new(&server).0.initial().await.is_err());
    });
}

#[test]
fn projected_token_is_reread_without_exposing_it() {
    run(async {
        let server = Server::serving(|_, _| reply(200, METADATA)).await;
        let fixture = Fixture::new(&server);
        fixture.0.initial().await.unwrap();
        std::fs::write(&fixture.0.token, "replacement-token").unwrap();
        fixture.0.initial().await.unwrap();
        let reads = server.received();
        assert_eq!(
            reads[0].header("Authorization"),
            Some("Bearer fixture-token")
        );
        assert_eq!(
            reads[1].header("Authorization"),
            Some("Bearer replacement-token")
        );
        std::fs::write(&fixture.0.token, vec![b'x'; 8193]).unwrap();
        assert!(fixture.0.initial().await.is_err());
        assert_eq!(server.requests(), 2);
    });
}

#[test]
fn stalled_authority_cannot_extend_the_last_proof() {
    run(async {
        let server = Server::serving(|_, request| {
            if request == 1 {
                Answer::After(Duration::from_millis(250), Box::new(reply(200, METADATA)))
            } else {
                Answer::Stall
            }
        })
        .await;
        let fixture = Fixture::new(&server);
        let before = Instant::now();
        let deadline = fixture.0.initial().await.unwrap();
        assert!(deadline < Instant::now() + WINDOW - Duration::from_millis(150));
        let reason = fixture.0.maintain(deadline).await;
        assert_eq!(reason, "Worker authorization expired");
        assert!(Instant::now() >= deadline);
        assert!(Instant::now() - before < Duration::from_secs(5));
        eprintln!("authorization fence after {:?}", Instant::now() - before);
    });
}

#[test]
fn only_new_positive_metadata_renews_authorization() {
    run(async {
        let status = Arc::new(AtomicUsize::new(200));
        let observed = status.clone();
        let server =
            Server::serving(move |_, _| reply(observed.load(Ordering::Relaxed) as u16, METADATA))
                .await;
        let fixture = Fixture::new(&server);
        let deadline = fixture.0.initial().await.unwrap();
        let revoke = async {
            tokio::time::sleep(Duration::from_millis(2500)).await;
            status.store(403, Ordering::Relaxed);
        };
        let expired = fixture.0.maintain(deadline);
        let (_, reason) = futures::join!(revoke, expired);
        assert_eq!(reason, "Worker authorization expired");
        assert!(Instant::now() > deadline);
        assert!(Instant::now() < deadline + Duration::from_secs(3));
    });
}

#[test]
fn native_authority_requires_a_trust_root() {
    assert!(Http::with_ca(b"").is_err());
    assert!(Http::with_ca(b"not a certificate").is_err());
}
