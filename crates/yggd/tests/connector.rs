//! `yggd connector`: from a component to an entry of the allowlist.

#[path = "../../ygg-connect/tests/common/guest.rs"]
mod guest;

use guest::{GBatch, Guest};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use ygg_core::policy::{Connectors, Tier};
use yggd::connector::{ConnectorCommand, Done, run};

struct Desk(tempfile::TempDir);

impl Desk {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }

    fn put(&self, name: &str, bytes: impl AsRef<[u8]>) -> PathBuf {
        let path = self.path(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, bytes).unwrap();
        path
    }

    async fn keygen(&self, name: &str) -> String {
        let out = self.path(name);
        run(ConnectorCommand::Keygen { out }).await.unwrap().text
    }

    async fn pack(&self, component: &[u8], manifest: Value) -> ygg_core::Result<Done> {
        run(ConnectorCommand::Pack {
            component: self.put("component.wasm", component),
            manifest: self.put("manifest.json", manifest.to_string()),
            out: Some(self.path("packages/acme.wasm")),
        })
        .await
    }

    async fn sign(&self, key: &str) -> ygg_core::Result<Done> {
        self.sign_as(key, Tier::Community).await
    }

    async fn sign_as(&self, key: &str, tier: Tier) -> ygg_core::Result<Done> {
        run(ConnectorCommand::Sign {
            package: self.path("packages/acme.wasm"),
            key: self.path(key),
            tier,
        })
        .await
    }

    async fn verify(&self, allowlist: &str) -> Done {
        run(ConnectorCommand::Verify {
            allowlist: self.put("connectors.yaml", allowlist),
            packages: self.path("packages"),
        })
        .await
        .unwrap()
    }
}

fn manifest() -> Value {
    json!({
        "name": "acme-tickets", "version": "1.2.0",
        "abi": "yggdrasil:connector@0.1.0", "data_types": ["chat"],
        "hosts": ["tickets.example.com"], "secrets": ["TICKETS_TOKEN"], "poll": true,
    })
}

fn component() -> Vec<u8> {
    guest::component(&Guest::fixed(GBatch::default()))
}

#[tokio::test]
async fn a_package_goes_from_the_publisher_to_the_allowlist() {
    let desk = Desk::new();
    std::fs::create_dir(desk.path("packages")).unwrap();
    let public = desk.keygen("publisher.key").await;
    let secret = std::fs::read_to_string(desk.path("publisher.key")).unwrap();
    assert!(!public.contains(secret.trim()));

    let packed = desk.pack(&component(), manifest()).await.unwrap();
    assert!(packed.good && packed.text.contains("name: acme-tickets"));
    let package = desk.path("packages/acme.wasm");
    let shown = run(ConnectorCommand::Inspect { package }).await.unwrap();
    let shown: Value = ygg_core::yaml::from_str(&shown.text).unwrap();
    assert_eq!(shown["manifest"]["hosts"], json!(["tickets.example.com"]));
    assert!(packed.text.contains(shown["sha256"].as_str().unwrap()));

    // The output is a whole file that the policy accepts.
    let signed = desk.sign("publisher.key").await.unwrap().text;
    assert!(!signed.contains(secret.trim()));
    let entry = Connectors::parse(&signed).unwrap().connectors.remove(0);
    assert!(public.contains(&entry.publisher_key));
    assert_eq!(
        (entry.poll_seconds, entry.name.as_str()),
        (300, "acme-tickets")
    );
    let good = desk.verify(&signed).await;
    assert!(good.good, "{}", good.text);
    assert!(
        good.text.starts_with("ok: acme-tickets 1.2.0: "),
        "{}",
        good.text
    );
    // The only note is about the key: nobody here knows this publisher.
    assert_eq!(good.text.matches("note:").count(), 1, "{}", good.text);
    assert!(
        good.text.contains("note: nobody in the list"),
        "{}",
        good.text
    );

    // Less than the connector asks for is fine, and shown.
    assert!(signed.contains("data_types:\n  - chat"), "{signed}");
    let less = signed.replace("secrets:\n  - TICKETS_TOKEN", "secrets: []");
    assert_ne!(less, signed);
    let less = desk.verify(&less).await;
    assert!(less.good, "{}", less.text);
    assert_eq!(less.text.matches("note:").count(), 2, "{}", less.text);

    // Another file in the folder is not a problem.
    desk.put("packages/other.wasm", b"something");
    desk.put("packages/readme.txt", b"not a package");
    let more = desk.verify(&signed).await;
    assert!(more.good, "{}", more.text);
    assert!(
        more.text.contains("not in the allowlist: "),
        "{}",
        more.text
    );
    assert!(!more.text.contains("readme"), "{}", more.text);
}

#[tokio::test]
async fn a_tier_needs_a_publisher_that_the_organization_knows() {
    let desk = Desk::new();
    std::fs::create_dir(desk.path("packages")).unwrap();
    let public = desk.keygen("publisher.key").await;
    desk.pack(&component(), manifest()).await.unwrap();
    let signed = desk.sign_as("publisher.key", Tier::Verified).await.unwrap();
    assert!(signed.text.contains("# This tier needs the public key"));
    let error = Connectors::parse(&signed.text).unwrap_err().to_string();
    assert!(error.contains("that is verified"), "{error}");

    let key = public.trim().strip_prefix("publisher_key: ").unwrap();
    let known = format!(
        "publishers:\n- {{ name: Acme, tier: verified, keys: [{key}], names: [acme-] }}\n{}",
        signed.text
    );
    let good = desk.verify(&known).await;
    assert!(good.good, "{}", good.text);
    assert!(
        good.text.contains("note: signed by the publisher Acme"),
        "{}",
        good.text
    );
}

#[tokio::test]
async fn verify_finds_what_the_server_would_refuse() {
    let desk = Desk::new();
    std::fs::create_dir(desk.path("packages")).unwrap();
    desk.keygen("publisher.key").await;
    desk.keygen("stranger.key").await;
    desk.pack(&component(), manifest()).await.unwrap();
    let signed = desk.sign("publisher.key").await.unwrap().text;
    let entry = |text: &str| Connectors::parse(text).unwrap().connectors.remove(0);
    let stranger = entry(&desk.sign("stranger.key").await.unwrap().text);

    let forged = signed.replace(&entry(&signed).signature, &stranger.signature);
    let renamed = signed.replace("name: acme-tickets", "name: other");
    let newer = signed.replace("1.2.0", "1.3.0");
    let sha = entry(&signed).sha256;
    let missing = signed.replace(&sha, &"0".repeat(64));
    for (text, why) in [
        (forged, "signature"),
        (renamed, "names the connector"),
        (newer, "pins version"),
        (missing, "no file in the folder"),
    ] {
        let found = desk.verify(&text).await;
        assert!(!found.good);
        assert!(found.text.starts_with("BAD: "), "{}", found.text);
        assert!(found.text.contains(why), "{why}: {}", found.text);
    }
}

#[tokio::test]
async fn bad_input_is_refused_before_anything_is_written() {
    let desk = Desk::new();
    std::fs::create_dir(desk.path("packages")).unwrap();
    desk.keygen("publisher.key").await;
    let key = std::fs::read(desk.path("publisher.key")).unwrap();
    let again = ConnectorCommand::Keygen {
        out: desk.path("publisher.key"),
    };
    let e = run(again).await.unwrap_err().to_string();
    assert!(e.contains("exists"), "{e}");
    assert_eq!(std::fs::read(desk.path("publisher.key")).unwrap(), key);

    let mut typo = manifest();
    typo["host"] = json!([]);
    // A component without the functions of the contract.
    let empty = b"\0asm\x0d\0\x01\0".to_vec();
    for (component, manifest, why) in [
        (component(), typo, "host"),
        (empty, manifest(), "poll-events"),
        (b"text".to_vec(), manifest(), "not a WebAssembly file"),
    ] {
        let e = desk
            .pack(&component, manifest)
            .await
            .unwrap_err()
            .to_string();
        assert!(e.contains(why), "{why}: {e}");
        assert!(!desk.path("packages/acme.wasm").exists());
    }
    desk.pack(&component(), manifest()).await.unwrap();
    desk.put("short.key", b"abc");
    assert!(desk.sign("short.key").await.is_err());
    let e = desk.sign("no.key").await.unwrap_err().to_string();
    assert!(e.contains("no.key"), "{e}");
}

#[cfg(unix)]
#[tokio::test]
async fn only_the_owner_can_read_the_secret_key() {
    use std::os::unix::fs::PermissionsExt as _;
    let desk = Desk::new();
    desk.keygen("publisher.key").await;
    let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&desk.path("publisher.key")), 0o600);
}
