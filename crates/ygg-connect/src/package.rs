//! Connector packages: one WebAssembly component file with the manifest
//! inside it, pinned by sha256 and signed by its publisher.
//!
//! The manifest is a custom section named [`SECTION`] that holds JSON. So one
//! sha256 pins the code and the manifest together. The organization's
//! allowlist entry ([`ConnectorEntry`]) pins that sha256 and carries the
//! publisher key and the ed25519 signature of the sha256 hex text.

use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use ygg_core::event::{EventKind, is_slug};
use ygg_core::policy::ConnectorEntry;
use ygg_core::{Error, Result};

/// The contract version that this host runs.
pub const ABI: &str = "yggdrasil:connector@0.1.0";

/// The name of the custom section that holds the manifest.
pub const SECTION: &str = "yggdrasil-connector";

/// Largest accepted manifest, in bytes.
pub const MAX_MANIFEST_BYTES: usize = 64 * 1024;

/// What a connector says about itself. It travels inside the package.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// Connector name, a slug. Equals the name in the allowlist.
    pub name: String,
    /// Version text. Equals the version in the allowlist.
    pub version: String,
    /// The contract version, for example `yggdrasil:connector@0.1.0`.
    pub abi: String,
    /// One line about what the connector reads.
    #[serde(default)]
    pub description: String,
    /// Who made it.
    #[serde(default)]
    pub publisher: String,
    /// License of the connector code (an SPDX expression).
    #[serde(default)]
    pub license: String,
    /// The event kinds it emits. Other kinds are refused at run time.
    pub data_types: Vec<EventKind>,
    /// Language codes of the text it handles. `["*"]` means any.
    #[serde(default = "any_language")]
    pub languages: Vec<String>,
    /// Hosts it asks to reach.
    #[serde(default)]
    pub hosts: Vec<String>,
    /// Secrets it asks to read.
    #[serde(default)]
    pub secrets: Vec<String>,
    /// True when it serves `poll-events`.
    #[serde(default)]
    pub poll: bool,
    /// True when it serves `webhook`.
    #[serde(default)]
    pub webhook: bool,
}

fn any_language() -> Vec<String> {
    vec!["*".into()]
}

impl Manifest {
    /// Check the fields. The abi must be the one this host runs.
    pub fn validate(&self) -> Result<()> {
        if !is_slug(&self.name) {
            return Err(Error::invalid(format!(
                "manifest: name {:?} must be a slug of a-z, 0-9, '-', '_' or '.'",
                self.name
            )));
        }
        if self.version.trim().is_empty() || self.version.len() > 64 {
            return Err(Error::invalid(
                "manifest: version must have 1 to 64 characters",
            ));
        }
        if self.abi != ABI {
            return Err(Error::invalid(format!(
                "manifest: abi {:?} is not supported; this host runs {ABI}",
                self.abi
            )));
        }
        if self.data_types.is_empty() {
            return Err(Error::invalid("manifest: data_types is empty"));
        }
        if self.languages.is_empty() || self.languages.iter().any(|l| l.trim().is_empty()) {
            return Err(Error::invalid(
                "manifest: languages needs at least one code (\"*\" means any)",
            ));
        }
        if !self.poll && !self.webhook {
            return Err(Error::invalid(
                "manifest: the connector must serve poll, webhook or both",
            ));
        }
        for h in &self.hosts {
            if h.is_empty() || h.contains(['/', '*', '@']) || h.contains(char::is_whitespace) {
                return Err(Error::invalid(format!(
                    "manifest: host {h:?} must be an exact host name"
                )));
            }
        }
        for s in &self.secrets {
            check_secret_name(s)?;
        }
        Ok(())
    }

    /// True when the connector handles text in this language.
    pub fn handles_language(&self, lang: &str) -> bool {
        self.languages
            .iter()
            .any(|l| l == "*" || l.eq_ignore_ascii_case(lang))
    }
}

/// Check a secret name: letters, digits, `_`, `-` and `.`, not only dots.
pub fn check_secret_name(name: &str) -> Result<()> {
    let ok = !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        && name.bytes().any(|b| b != b'.');
    if ok {
        Ok(())
    } else {
        Err(Error::invalid(format!(
            "secret name {name:?} must use only letters, digits, '_', '-' and '.'"
        )))
    }
}

// ------------------------------------------------------------ wasm sections

const MAGIC: &[u8; 4] = b"\0asm";
const COMPONENT_VERSION: [u8; 4] = [0x0d, 0x00, 0x01, 0x00];

/// One top-level section: id, start of its content, end of its content, and
/// the start of the section header.
struct Section {
    id: u8,
    header: usize,
    start: usize,
    end: usize,
}

fn read_leb(bytes: &[u8], pos: &mut usize) -> Result<u32> {
    let mut out: u64 = 0;
    for i in 0..5 {
        let b = *bytes
            .get(*pos)
            .ok_or_else(|| Error::invalid("package: the file ends inside a number"))?;
        *pos += 1;
        out |= u64::from(b & 0x7f) << (7 * i);
        if b & 0x80 == 0 {
            return u32::try_from(out).map_err(|_| Error::invalid("package: number too large"));
        }
    }
    Err(Error::invalid("package: number too long"))
}

fn write_leb(out: &mut Vec<u8>, mut v: u32) {
    loop {
        let byte = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(byte);
            return;
        }
        out.push(byte | 0x80);
    }
}

/// The top-level sections of a component. Nested modules are not entered.
fn sections(wasm: &[u8]) -> Result<Vec<Section>> {
    if wasm.len() < 8 || &wasm[..4] != MAGIC {
        return Err(Error::invalid("package: not a WebAssembly file"));
    }
    if wasm[4..8] != COMPONENT_VERSION {
        return Err(Error::invalid(
            "package: not a WebAssembly component (a core module needs `wasm-tools component new` or a component toolchain)",
        ));
    }
    let mut out = Vec::new();
    let mut pos = 8;
    while pos < wasm.len() {
        let header = pos;
        let id = wasm[pos];
        pos += 1;
        let size = read_leb(wasm, &mut pos)? as usize;
        let end = pos
            .checked_add(size)
            .filter(|e| *e <= wasm.len())
            .ok_or_else(|| Error::invalid("package: a section runs past the end of the file"))?;
        out.push(Section {
            id,
            header,
            start: pos,
            end,
        });
        pos = end;
    }
    Ok(out)
}

/// The name and payload of a custom section.
fn custom<'a>(wasm: &'a [u8], s: &Section) -> Result<(&'a str, &'a [u8])> {
    let mut pos = s.start;
    let len = read_leb(wasm, &mut pos)? as usize;
    let name_end = pos
        .checked_add(len)
        .filter(|e| *e <= s.end)
        .ok_or_else(|| Error::invalid("package: bad custom section name"))?;
    let name = std::str::from_utf8(&wasm[pos..name_end])
        .map_err(|_| Error::invalid("package: custom section name is not UTF-8"))?;
    Ok((name, &wasm[name_end..s.end]))
}

/// Read the manifest from a package. Fails when it is missing, appears
/// twice, or is not a valid manifest.
pub fn read_manifest(wasm: &[u8]) -> Result<Manifest> {
    let mut found: Option<&[u8]> = None;
    for s in sections(wasm)? {
        if s.id != 0 {
            continue;
        }
        let (name, payload) = custom(wasm, &s)?;
        if name == SECTION {
            if found.is_some() {
                return Err(Error::invalid(format!(
                    "package: the section {SECTION} appears twice"
                )));
            }
            found = Some(payload);
        }
    }
    let payload = found.ok_or_else(|| {
        Error::invalid(format!(
            "package: no manifest (custom section {SECTION}); pack the component first"
        ))
    })?;
    if payload.len() > MAX_MANIFEST_BYTES {
        return Err(Error::invalid("package: the manifest is too large"));
    }
    let manifest: Manifest = serde_json::from_slice(payload)
        .map_err(|e| Error::invalid(format!("package: the manifest is not valid: {e}")))?;
    manifest.validate()?;
    Ok(manifest)
}

/// Put a manifest into a component. An old manifest section is replaced.
/// The result is the package file.
pub fn pack(wasm: &[u8], manifest: &Manifest) -> Result<Vec<u8>> {
    manifest.validate()?;
    let json = serde_json::to_vec(manifest)?;
    if json.len() > MAX_MANIFEST_BYTES {
        return Err(Error::invalid("package: the manifest is too large"));
    }
    let mut out = Vec::with_capacity(wasm.len() + json.len() + 32);
    out.extend_from_slice(&wasm[..8.min(wasm.len())]);
    for s in sections(wasm)? {
        if s.id == 0 && custom(wasm, &s)?.0 == SECTION {
            continue;
        }
        out.extend_from_slice(&wasm[s.header..s.end]);
    }
    let mut content = Vec::with_capacity(json.len() + 32);
    write_leb(&mut content, SECTION.len() as u32);
    content.extend_from_slice(SECTION.as_bytes());
    content.extend_from_slice(&json);
    out.push(0);
    write_leb(&mut out, content.len() as u32);
    out.extend_from_slice(&content);
    Ok(out)
}

// ------------------------------------------------------- digest and signing

/// The sha256 of a package file, in lowercase hex. This is what the
/// allowlist pins and what the publisher signs.
pub fn digest(package: &[u8]) -> String {
    ygg_core::ids::sha256_hex(package)
}

/// An ed25519 key pair of a publisher, in hex.
#[derive(Clone, PartialEq, Eq)]
pub struct KeyPair {
    /// The secret key (32 bytes, 64 hex characters). Keep it out of Git.
    pub secret: String,
    /// The public key (32 bytes, 64 hex characters). It goes into the
    /// allowlist as `publisher_key`.
    pub public: String,
}

impl std::fmt::Debug for KeyPair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyPair")
            .field("public", &self.public)
            .finish_non_exhaustive()
    }
}

/// Make a new publisher key pair from the system's random source.
pub fn generate_key() -> Result<KeyPair> {
    let mut seed = [0u8; 32];
    getrandom::fill(&mut seed).map_err(|e| Error::internal(format!("random source: {e}")))?;
    let key = SigningKey::from_bytes(&seed);
    Ok(KeyPair {
        secret: hex::encode(key.to_bytes()),
        public: hex::encode(key.verifying_key().to_bytes()),
    })
}

fn hex32(what: &str, text: &str) -> Result<[u8; 32]> {
    let bytes =
        hex::decode(text.trim()).map_err(|_| Error::invalid(format!("{what} is not hex")))?;
    bytes
        .try_into()
        .map_err(|_| Error::invalid(format!("{what} must be 32 bytes (64 hex characters)")))
}

/// The public key of a secret key, in hex.
pub fn public_key(secret_hex: &str) -> Result<String> {
    let key = SigningKey::from_bytes(&hex32("the secret key", secret_hex)?);
    Ok(hex::encode(key.verifying_key().to_bytes()))
}

/// Sign the sha256 hex text of a package. Gives the signature in hex.
pub fn sign(secret_hex: &str, sha256_hex: &str) -> Result<String> {
    let key = SigningKey::from_bytes(&hex32("the secret key", secret_hex)?);
    let message = sha256_hex.trim().to_ascii_lowercase();
    Ok(hex::encode(key.sign(message.as_bytes()).to_bytes()))
}

/// Check a signature of a sha256 hex text.
pub fn verify_signature(public_hex: &str, sha256_hex: &str, signature_hex: &str) -> Result<()> {
    let key = VerifyingKey::from_bytes(&hex32("the publisher key", public_hex)?)
        .map_err(|_| Error::invalid("the publisher key is not a valid ed25519 key"))?;
    let sig_bytes = hex::decode(signature_hex.trim())
        .map_err(|_| Error::invalid("the signature is not hex"))?;
    let sig = Signature::from_slice(&sig_bytes)
        .map_err(|_| Error::invalid("the signature must be 64 bytes (128 hex characters)"))?;
    let message = sha256_hex.trim().to_ascii_lowercase();
    key.verify_strict(message.as_bytes(), &sig)
        .map_err(|_| Error::Denied("the signature does not match the publisher key".into()))
}

/// A package that passed every check, with the differences between what the
/// manifest asks and what the allowlist grants.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Verified {
    /// The sha256 of the file.
    pub sha256: String,
    /// The manifest from the file.
    pub manifest: Manifest,
    /// Differences between the manifest and the grant. They do not stop the
    /// connector: the grant always wins.
    pub warnings: Vec<String>,
}

/// Check a package file against its allowlist entry: the hash, the
/// signature, the manifest, the name and version, the abi. The checks run
/// in this order and the first failure is the error.
pub fn verify(entry: &ConnectorEntry, package: &[u8]) -> Result<Verified> {
    let sha = digest(package);
    if !sha.eq_ignore_ascii_case(entry.sha256.trim()) {
        return Err(Error::Denied(format!(
            "{}: the file hash {sha} is not the pinned sha256 {}",
            entry.name, entry.sha256
        )));
    }
    verify_signature(&entry.publisher_key, &sha, &entry.signature)
        .map_err(|e| Error::Denied(format!("{}: {}", entry.name, strip_code(&e))))?;
    let manifest = read_manifest(package)
        .map_err(|e| Error::invalid(format!("{}: {}", entry.name, strip_code(&e))))?;
    if manifest.name != entry.name {
        return Err(Error::invalid(format!(
            "{}: the manifest names the connector {:?}",
            entry.name, manifest.name
        )));
    }
    if manifest.version != entry.version {
        return Err(Error::invalid(format!(
            "{}: the allowlist pins version {:?}, the manifest says {:?}",
            entry.name, entry.version, manifest.version
        )));
    }
    let warnings = grant_differences(entry, &manifest);
    Ok(Verified {
        sha256: sha,
        manifest,
        warnings,
    })
}

/// The message of an error without its kind prefix.
fn strip_code(e: &Error) -> String {
    match e {
        Error::NotFound(s)
        | Error::Invalid(s)
        | Error::Conflict(s)
        | Error::Denied(s)
        | Error::Unavailable(s)
        | Error::External(s)
        | Error::Internal(s) => s.clone(),
        other => other.to_string(),
    }
}

/// The name of an event kind, as in the manifest.
fn kind_name(kind: EventKind) -> String {
    let name = serde_json::to_value(kind).ok();
    let name = name.as_ref().and_then(|v| v.as_str());
    name.unwrap_or_default().to_string()
}

/// What the manifest asks and the entry does not grant, and the other way
/// round. The grant is what counts at run time.
pub fn grant_differences(entry: &ConnectorEntry, manifest: &Manifest) -> Vec<String> {
    let lower =
        |v: &[String]| -> BTreeSet<String> { v.iter().map(|h| h.to_ascii_lowercase()).collect() };
    let asked = lower(&manifest.hosts);
    let granted = lower(&entry.hosts);
    let mut out = Vec::new();
    for h in asked.difference(&granted) {
        out.push(format!("the manifest asks for host {h}, the allowlist does not grant it: calls to it are refused"));
    }
    for h in granted.difference(&asked) {
        out.push(format!(
            "the allowlist grants host {h}, the manifest does not ask for it"
        ));
    }
    let asked: BTreeSet<&String> = manifest.secrets.iter().collect();
    let granted: BTreeSet<&String> = entry.secrets.iter().collect();
    for s in asked.difference(&granted) {
        out.push(format!("the manifest asks for secret {s}, the allowlist does not grant it: reads of it are refused"));
    }
    for s in granted.difference(&asked) {
        out.push(format!(
            "the allowlist grants secret {s}, the manifest does not ask for it"
        ));
    }
    if let Some(granted) = &entry.data_types {
        for k in manifest.data_types.iter().filter(|k| !granted.contains(k)) {
            let kind = kind_name(*k);
            out.push(format!("the manifest names the kind {kind}, the allowlist does not grant it: such events are left out"));
        }
        for k in granted.iter().filter(|k| !manifest.data_types.contains(k)) {
            let kind = kind_name(*k);
            out.push(format!(
                "the allowlist grants the kind {kind}, the manifest does not name it"
            ));
        }
    }
    for lang in entry
        .languages
        .iter()
        .filter(|l| !manifest.handles_language(l))
    {
        out.push(format!(
            "the allowlist wants the language {lang}, the manifest names only {}",
            manifest.languages.join(", ")
        ));
    }
    if entry.poll_seconds > 0 && !manifest.poll {
        out.push("the allowlist sets poll_seconds, but the connector does not serve poll: it is not polled".into());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use ygg_core::policy::Tier;

    /// The smallest valid component: the header and nothing else.
    fn empty_component() -> Vec<u8> {
        let mut v = MAGIC.to_vec();
        v.extend_from_slice(&COMPONENT_VERSION);
        v
    }

    fn manifest() -> Manifest {
        Manifest {
            name: "acme-tickets".into(),
            version: "1.2.0".into(),
            abi: ABI.into(),
            description: "Tickets of the Acme tracker".into(),
            publisher: "Acme".into(),
            license: "Apache-2.0".into(),
            data_types: vec![EventKind::Ticket],
            languages: vec!["*".into()],
            hosts: vec!["tickets.example.com".into()],
            secrets: vec!["TICKETS_TOKEN".into()],
            poll: true,
            webhook: false,
        }
    }

    fn entry(package: &[u8], key: &KeyPair) -> ConnectorEntry {
        let sha = digest(package);
        ConnectorEntry {
            name: "acme-tickets".into(),
            version: "1.2.0".into(),
            tier: Tier::Verified,
            signature: sign(&key.secret, &sha).unwrap(),
            sha256: sha,
            publisher_key: key.public.clone(),
            hosts: vec!["tickets.example.com".into()],
            secrets: vec!["TICKETS_TOKEN".into()],
            data_types: None,
            languages: vec![],
            poll_seconds: 60,
            config: serde_json::Value::Null,
        }
    }

    #[test]
    fn pack_and_read_the_manifest() {
        let package = pack(&empty_component(), &manifest()).unwrap();
        assert_eq!(read_manifest(&package).unwrap(), manifest());
        // Packing again replaces the section instead of adding a second one.
        let mut m = manifest();
        m.version = "1.3.0".into();
        let again = pack(&package, &m).unwrap();
        assert_eq!(read_manifest(&again).unwrap().version, "1.3.0");
        assert_eq!(
            sections(&again).unwrap().len(),
            1,
            "one manifest section, no copy"
        );
    }

    #[test]
    fn missing_or_bad_manifests_are_refused() {
        let err = read_manifest(&empty_component()).unwrap_err();
        assert!(err.to_string().contains("no manifest"), "{err}");
        // A core module is not a component.
        let core = b"\0asm\x01\0\0\0".to_vec();
        assert!(
            read_manifest(&core)
                .unwrap_err()
                .to_string()
                .contains("not a WebAssembly component")
        );
        assert!(read_manifest(b"hello").is_err());
        // An unsupported abi.
        let mut m = manifest();
        m.abi = "yggdrasil:connector@9.0.0".into();
        assert!(pack(&empty_component(), &m).is_err());
        // A section that claims more bytes than the file has.
        let mut broken = empty_component();
        broken.extend_from_slice(&[0, 0x7f, 1, b'x']);
        assert!(read_manifest(&broken).is_err());
        // Two manifest sections.
        let once = pack(&empty_component(), &manifest()).unwrap();
        let mut twice = once.clone();
        twice.extend_from_slice(&once[8..]);
        assert!(
            read_manifest(&twice)
                .unwrap_err()
                .to_string()
                .contains("twice")
        );
        // Unknown fields are refused, so a typo cannot hide a permission.
        let mut c = empty_component();
        let json = br#"{"name":"a","version":"1","abi":"yggdrasil:connector@0.1.0","data_types":["chat"],"poll":true,"host":["x"]}"#;
        let mut content = Vec::new();
        write_leb(&mut content, SECTION.len() as u32);
        content.extend_from_slice(SECTION.as_bytes());
        content.extend_from_slice(json);
        c.push(0);
        write_leb(&mut c, content.len() as u32);
        c.extend_from_slice(&content);
        assert!(
            read_manifest(&c)
                .unwrap_err()
                .to_string()
                .contains("unknown field")
        );
    }

    #[test]
    fn sign_and_verify() {
        let key = generate_key().unwrap();
        assert_eq!(public_key(&key.secret).unwrap(), key.public);
        assert!(
            !format!("{key:?}").contains(&key.secret),
            "debug output hides the secret"
        );
        let package = pack(&empty_component(), &manifest()).unwrap();
        let e = entry(&package, &key);
        let v = verify(&e, &package).unwrap();
        assert_eq!(v.manifest, manifest());
        assert!(v.warnings.is_empty(), "{:?}", v.warnings);
    }

    #[test]
    fn one_changed_byte_is_refused() {
        let key = generate_key().unwrap();
        let package = pack(&empty_component(), &manifest()).unwrap();
        let e = entry(&package, &key);
        for i in [0, 9, package.len() - 1] {
            let mut bad = package.clone();
            bad[i] ^= 1;
            let err = verify(&e, &bad).unwrap_err();
            assert!(matches!(err, Error::Denied(_)), "{err}");
            assert!(err.to_string().contains("not the pinned sha256"), "{err}");
        }
    }

    #[test]
    fn wrong_key_or_signature_is_refused() {
        let key = generate_key().unwrap();
        let other = generate_key().unwrap();
        let package = pack(&empty_component(), &manifest()).unwrap();
        let mut e = entry(&package, &key);
        e.publisher_key = other.public.clone();
        let err = verify(&e, &package).unwrap_err();
        assert!(err.to_string().contains("does not match"), "{err}");

        let mut e = entry(&package, &key);
        e.signature = sign(&other.secret, &e.sha256).unwrap();
        assert!(matches!(verify(&e, &package), Err(Error::Denied(_))));

        // A signature of another hash does not move to this package.
        let mut e = entry(&package, &key);
        e.signature = sign(&key.secret, &"0".repeat(64)).unwrap();
        assert!(matches!(verify(&e, &package), Err(Error::Denied(_))));

        let mut e = entry(&package, &key);
        e.signature = "zz".into();
        assert!(verify(&e, &package).is_err());
    }

    #[test]
    fn name_or_version_mismatch_is_refused() {
        let key = generate_key().unwrap();
        let package = pack(&empty_component(), &manifest()).unwrap();

        let mut m = manifest();
        m.name = "acme-tickets-2".into();
        let renamed = pack(&empty_component(), &m).unwrap();
        let err = verify(&entry(&renamed, &key), &renamed).unwrap_err();
        assert!(err.to_string().contains("names the connector"), "{err}");

        let mut e = entry(&package, &key);
        e.version = "1.2.1".into();
        let err = verify(&e, &package).unwrap_err();
        assert!(err.to_string().contains("pins version"), "{err}");
    }

    #[test]
    fn grant_differences_are_warnings() {
        let key = generate_key().unwrap();
        let package = pack(&empty_component(), &manifest()).unwrap();
        let mut e = entry(&package, &key);
        e.hosts = vec!["TICKETS.example.com".into(), "extra.example.com".into()];
        e.secrets = vec![];
        let v = verify(&e, &package).unwrap();
        let text = v.warnings.join("\n");
        assert!(
            !text.contains("asks for host"),
            "case does not matter: {text}"
        );
        assert!(text.contains("grants host extra.example.com"), "{text}");
        assert!(text.contains("asks for secret TICKETS_TOKEN"), "{text}");
    }

    #[test]
    fn secret_names_are_checked() {
        for good in ["TOKEN", "api-key", "a.b_c"] {
            check_secret_name(good).unwrap();
        }
        for bad in ["", "..", "a/b", "a b", "../x"] {
            assert!(check_secret_name(bad).is_err(), "{bad}");
        }
    }
}
