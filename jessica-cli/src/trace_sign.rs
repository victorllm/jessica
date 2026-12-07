//! Detached Ed25519 signatures over trace and bundle digests.
//!
//! The signature contract is documented in `Arch.md` section 20. This module
//! owns key files, the canonical signing message, signature envelopes, and
//! the trust store. It never writes a private key into a trace, bundle, log,
//! or error message.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

/// Identifier of the detached signature envelope.
pub(crate) const SIGNATURE_FORMAT: &str = "jessica.trace.signature.v1";
/// Identifier of a private key file.
pub(crate) const KEY_FORMAT: &str = "jessica.trace.key.v1";
/// Identifier of a public key file.
pub(crate) const PUBLIC_KEY_FORMAT: &str = "jessica.trace.public_key.v1";
/// The only supported signature algorithm.
pub(crate) const ALGORITHM: &str = "ed25519";

/// Domain-separation prefix for every canonical signing message.
const DOMAIN: &[u8] = b"jessica.trace.signature.v1\0";
/// Maximum accepted key or signature file size.
const MAX_FILE_BYTES: u64 = 64 * 1024;
/// Key id prefix.
const KEY_ID_PREFIX: &str = "sha256:";

/// Errors produced by key loading, signing, and verification.
#[derive(Debug, Error)]
pub(crate) enum SignatureError {
    /// A key or signature file could not be read or written.
    #[error("signature I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// A key or signature file is not valid JSON or has an invalid shape.
    #[error("signature JSON error: {0}")]
    Json(#[from] serde_json::Error),
    /// A key file or key id is invalid.
    #[error("invalid key: {0}")]
    Key(String),
    /// A signature is malformed or does not verify.
    #[error("invalid signature: {0}")]
    Invalid(String),
    /// The signing key is not present in the supplied trust store.
    #[error("untrusted signing key `{0}`")]
    Untrusted(String),
    /// The operating system did not provide randomness.
    #[error("system randomness is unavailable: {0}")]
    Random(String),
}

/// One Ed25519 key pair with its stable key id.
pub(crate) struct KeyPair {
    signing: SigningKey,
    key_id: String,
    created_at: String,
}

impl std::fmt::Debug for KeyPair {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("KeyPair")
            .field("key_id", &self.key_id)
            .field("created_at", &self.created_at)
            .finish_non_exhaustive()
    }
}

impl KeyPair {
    /// Generates a fresh Ed25519 key pair from the operating system RNG.
    pub(crate) fn generate() -> Result<Self, SignatureError> {
        let mut seed = [0_u8; 32];
        getrandom::fill(&mut seed).map_err(|error| SignatureError::Random(error.to_string()))?;
        let signing = SigningKey::from_bytes(&seed);
        seed.fill(0);
        let key_id = key_id_for(&signing.verifying_key().to_bytes());
        Ok(Self {
            signing,
            key_id,
            created_at: now_rfc3339(),
        })
    }

    /// Returns the stable `sha256:…` key id.
    pub(crate) fn key_id(&self) -> &str {
        &self.key_id
    }

    /// Returns the lowercase hex public key.
    pub(crate) fn public_key_hex(&self) -> String {
        hex_encode(&self.signing.verifying_key().to_bytes())
    }

    /// Signs the exact bytes of a canonical message.
    pub(crate) fn sign(&self, message: &[u8]) -> [u8; 64] {
        self.signing.sign(message).to_bytes()
    }

    /// Writes the private key to `path` and the public key to `<path>.pub`.
    ///
    /// Existing files are refused unless `force` is set. Symbolic links and
    /// the private key's group/other permission bits are rejected.
    pub(crate) fn save(&self, path: &Path, force: bool) -> Result<PathBuf, SignatureError> {
        let private = PrivateKeyFile {
            schema_version: 1,
            format: KEY_FORMAT.to_owned(),
            algorithm: ALGORITHM.to_owned(),
            key_id: self.key_id.clone(),
            public_key: self.public_key_hex(),
            private_key: hex_encode(&self.signing.to_bytes()),
            created_at: self.created_at.clone(),
        };
        write_new_file(path, &serde_json::to_vec_pretty(&private)?, 0o600, force)?;
        let public_path = public_path(path);
        let public = PublicKeyFile {
            schema_version: 1,
            format: PUBLIC_KEY_FORMAT.to_owned(),
            algorithm: ALGORITHM.to_owned(),
            key_id: self.key_id.clone(),
            public_key: self.public_key_hex(),
            created_at: self.created_at.clone(),
        };
        write_new_file(
            &public_path,
            &serde_json::to_vec_pretty(&public)?,
            0o644,
            force,
        )?;
        Ok(public_path)
    }

    /// Loads and validates a private key file.
    ///
    /// On Unix the file must not grant any group or other permission.
    pub(crate) fn load(path: &Path) -> Result<Self, SignatureError> {
        check_not_symlink(path)?;
        check_owner_only(path)?;
        let bytes = read_limited(path)?;
        let file: PrivateKeyFile = serde_json::from_slice(&bytes)?;
        file.validate()?;
        let signing = signing_key_from_hex(&file.private_key)?;
        let public = signing.verifying_key().to_bytes();
        let expected = hex_decode(&file.public_key)?;
        if expected.as_slice() != public.as_slice() {
            return Err(SignatureError::Key(
                "the private key does not match its recorded public key".to_owned(),
            ));
        }
        if key_id_for(&public) != file.key_id {
            return Err(SignatureError::Key(
                "the key id does not match the public key".to_owned(),
            ));
        }
        Ok(Self {
            signing,
            key_id: file.key_id,
            created_at: file.created_at,
        })
    }

    /// Writes or prints this key pair's public key.
    ///
    /// Without `out`, the public key JSON is printed to stdout. The private
    /// key is never printed.
    pub(crate) fn export_public(
        &self,
        out: Option<&Path>,
        force: bool,
    ) -> Result<(), SignatureError> {
        let public = PublicKeyFile {
            schema_version: 1,
            format: PUBLIC_KEY_FORMAT.to_owned(),
            algorithm: ALGORITHM.to_owned(),
            key_id: self.key_id.clone(),
            public_key: self.public_key_hex(),
            created_at: self.created_at.clone(),
        };
        match out {
            Some(path) => {
                write_new_file(path, &serde_json::to_vec_pretty(&public)?, 0o644, force)?;
                println!("public key: {}", path.display());
                println!("key id:     {}", self.key_id);
            }
            None => println!("{}", serde_json::to_string_pretty(&public)?),
        }
        Ok(())
    }
}

/// One public key and its key id.
pub(crate) struct PublicKey {
    key_id: String,
    verifying: VerifyingKey,
}

impl PublicKey {
    /// Loads one public key file.
    pub(crate) fn load(path: &Path) -> Result<Self, SignatureError> {
        check_not_symlink(path)?;
        let bytes = read_limited(path)?;
        let file: PublicKeyFile = serde_json::from_slice(&bytes)?;
        file.validate()?;
        let verifying = verifying_key_from_hex(&file.public_key)?;
        Ok(Self {
            key_id: file.key_id,
            verifying,
        })
    }
}

/// A set of public keys that the caller explicitly trusts.
#[derive(Debug)]
pub(crate) struct TrustStore {
    keys: BTreeMap<String, VerifyingKey>,
}

impl TrustStore {
    /// Creates a trust store from one public key file.
    pub(crate) fn from_public_key(path: &Path) -> Result<Self, SignatureError> {
        let key = PublicKey::load(path)?;
        let mut keys = BTreeMap::new();
        keys.insert(key.key_id, key.verifying);
        Ok(Self { keys })
    }

    /// Loads every `*.pub` or `*.json` public key in a directory.
    ///
    /// Symbolic links and non-regular files are skipped. A duplicate key id
    /// with different key bytes is rejected; an empty directory is rejected.
    pub(crate) fn from_dir(dir: &Path) -> Result<Self, SignatureError> {
        let mut keys: BTreeMap<String, VerifyingKey> = BTreeMap::new();
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            let metadata = fs::symlink_metadata(&path)?;
            if !metadata.file_type().is_file() {
                continue;
            }
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with('.') || !(name.ends_with(".pub") || name.ends_with(".json")) {
                continue;
            }
            let key = PublicKey::load(&path)?;
            match keys.get(&key.key_id) {
                Some(existing)
                    if existing.to_bytes().as_slice() != key.verifying.to_bytes().as_slice() =>
                {
                    return Err(SignatureError::Key(format!(
                        "trust directory contains two different keys for `{}`",
                        key.key_id
                    )));
                }
                Some(_) => {}
                None => {
                    keys.insert(key.key_id, key.verifying);
                }
            }
        }
        if keys.is_empty() {
            return Err(SignatureError::Key(
                "trust directory contains no public keys".to_owned(),
            ));
        }
        Ok(Self { keys })
    }

    /// Returns the trusted key for a key id, if any.
    pub(crate) fn get(&self, key_id: &str) -> Option<&VerifyingKey> {
        self.keys.get(key_id)
    }
}

/// The signed subject embedded in a signature envelope.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct SignaturePayload {
    kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest_format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    entries: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    live_turns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pruned_turns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bundle_format: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bundle_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    aggregate_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    turns: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tombstones: Option<u64>,
}

impl SignaturePayload {
    /// Builds a turn-digest payload.
    pub(crate) fn turn(
        turn_id: impl Into<String>,
        digest_format: impl Into<String>,
        digest: impl Into<String>,
        entries: u64,
    ) -> Self {
        Self {
            kind: "turn".to_owned(),
            turn_id: Some(turn_id.into()),
            digest_format: Some(digest_format.into()),
            digest: Some(digest.into()),
            entries: Some(entries),
            live_turns: None,
            pruned_turns: None,
            bundle_format: None,
            bundle_version: None,
            aggregate_digest: None,
            turns: None,
            tombstones: None,
        }
    }

    /// Builds a bundle aggregate-digest payload.
    pub(crate) fn bundle(
        bundle_format: impl Into<String>,
        bundle_version: u32,
        aggregate_digest: impl Into<String>,
        turns: u64,
        tombstones: u64,
    ) -> Self {
        Self {
            kind: "bundle".to_owned(),
            turn_id: None,
            digest_format: None,
            digest: None,
            entries: None,
            live_turns: None,
            pruned_turns: None,
            bundle_format: Some(bundle_format.into()),
            bundle_version: Some(bundle_version),
            aggregate_digest: Some(aggregate_digest.into()),
            turns: Some(turns),
            tombstones: Some(tombstones),
        }
    }

    /// Builds a full-state lifecycle-digest payload.
    pub(crate) fn lifecycle(
        digest_format: impl Into<String>,
        digest: impl Into<String>,
        live_turns: u64,
        pruned_turns: u64,
    ) -> Self {
        Self {
            kind: "lifecycle".to_owned(),
            turn_id: None,
            digest_format: Some(digest_format.into()),
            digest: Some(digest.into()),
            entries: None,
            live_turns: Some(live_turns),
            pruned_turns: Some(pruned_turns),
            bundle_format: None,
            bundle_version: None,
            aggregate_digest: None,
            turns: None,
            tombstones: None,
        }
    }

    /// Returns the lower-case payload kind.
    pub(crate) fn kind(&self) -> &str {
        &self.kind
    }

    /// Returns the signed turn id for a turn payload.
    pub(crate) fn turn_id(&self) -> Option<&str> {
        self.turn_id.as_deref()
    }

    /// Returns the signed digest for a turn or lifecycle payload.
    pub(crate) fn digest(&self) -> Option<&str> {
        self.digest.as_deref()
    }

    /// Returns the signed digest format for a turn or lifecycle payload.
    pub(crate) fn digest_format(&self) -> Option<&str> {
        self.digest_format.as_deref()
    }

    /// Returns the signed entry count for a turn payload.
    pub(crate) fn entries(&self) -> Option<u64> {
        self.entries
    }

    /// Returns the signed bundle aggregate digest.
    pub(crate) fn aggregate_digest(&self) -> Option<&str> {
        self.aggregate_digest.as_deref()
    }

    /// Validates that exactly the fields required by `kind` are present.
    fn validate(&self) -> Result<(), SignatureError> {
        match self.kind.as_str() {
            "turn" => {
                require(Some(self.turn_id.as_deref()), "turn_id")?;
                require(Some(self.digest_format.as_deref()), "digest_format")?;
                require(Some(self.digest.as_deref()), "digest")?;
                if self.entries.is_none() {
                    return Err(SignatureError::Invalid(
                        "a turn signature requires `entries`".to_owned(),
                    ));
                }
                reject(&[
                    self.live_turns,
                    self.pruned_turns,
                    self.bundle_version.map(u64::from),
                    self.turns,
                    self.tombstones,
                ])?;
                reject_str(&[&self.bundle_format, &self.aggregate_digest])?;
            }
            "lifecycle" => {
                require(Some(self.digest_format.as_deref()), "digest_format")?;
                require(Some(self.digest.as_deref()), "digest")?;
                if self.live_turns.is_none() || self.pruned_turns.is_none() {
                    return Err(SignatureError::Invalid(
                        "a lifecycle signature requires `live_turns` and `pruned_turns`".to_owned(),
                    ));
                }
                reject(&[
                    self.entries,
                    self.bundle_version.map(u64::from),
                    self.turns,
                    self.tombstones,
                ])?;
                reject_str(&[&self.turn_id, &self.bundle_format, &self.aggregate_digest])?;
            }
            "bundle" => {
                require(Some(self.bundle_format.as_deref()), "bundle_format")?;
                require(Some(self.aggregate_digest.as_deref()), "aggregate_digest")?;
                if self.bundle_version.is_none()
                    || self.turns.is_none()
                    || self.tombstones.is_none()
                {
                    return Err(SignatureError::Invalid(
                        "a bundle signature requires `bundle_version`, `turns`, and `tombstones`"
                            .to_owned(),
                    ));
                }
                reject(&[self.entries, self.live_turns, self.pruned_turns])?;
                reject_str(&[&self.turn_id, &self.digest_format, &self.digest])?;
            }
            other => {
                return Err(SignatureError::Invalid(format!(
                    "unknown signature kind `{other}`"
                )));
            }
        }
        if let Some(format) = self.digest_format.as_deref()
            && format.is_empty()
        {
            return Err(SignatureError::Invalid(
                "the signature digest format is empty".to_owned(),
            ));
        }
        if let Some(digest) = self.digest.as_deref() {
            require_sha256(digest, "digest")?;
        }
        if let Some(digest) = self.aggregate_digest.as_deref() {
            require_sha256(digest, "aggregate_digest")?;
        }
        if let Some(version) = self.bundle_version
            && version < 3
        {
            return Err(SignatureError::Invalid(
                "a bundle signature must cover bundle v3 or newer".to_owned(),
            ));
        }
        Ok(())
    }
}

/// One detached signature envelope.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct SignatureEnvelope {
    schema_version: u32,
    format: String,
    algorithm: String,
    key_id: String,
    public_key: String,
    signed_at: String,
    payload: SignaturePayload,
    signature: String,
}

impl SignatureEnvelope {
    /// Signs a payload with a key pair and writes the envelope in memory.
    pub(crate) fn sign(
        payload: SignaturePayload,
        key: &KeyPair,
        signed_at: impl Into<String>,
    ) -> Result<Self, SignatureError> {
        payload.validate()?;
        let key_id = key.key_id().to_owned();
        let signed_at = signed_at.into();
        let message = canonical_message(ALGORITHM, &key_id, &payload, &signed_at)?;
        let signature = key.sign(&message);
        Ok(Self {
            schema_version: 1,
            format: SIGNATURE_FORMAT.to_owned(),
            algorithm: ALGORITHM.to_owned(),
            key_id,
            public_key: key.public_key_hex(),
            signed_at,
            payload,
            signature: hex_encode(&signature),
        })
    }

    /// Returns the signed payload.
    pub(crate) fn payload(&self) -> &SignaturePayload {
        &self.payload
    }

    /// Returns the signing key id.
    pub(crate) fn key_id(&self) -> &str {
        &self.key_id
    }

    /// Returns the self-asserted signing time.
    pub(crate) fn signed_at(&self) -> &str {
        &self.signed_at
    }

    /// Verifies the envelope against an explicit trust store.
    ///
    /// The trusted key must match both the declared key id and public key.
    /// An untrusted key is a distinct error from a bad signature.
    pub(crate) fn verify(&self, trust: &TrustStore) -> Result<(), SignatureError> {
        self.validate_shape()?;
        let trusted = trust
            .get(&self.key_id)
            .ok_or_else(|| SignatureError::Untrusted(self.key_id.clone()))?;
        let declared = hex_decode(&self.public_key)?;
        if trusted.to_bytes().as_slice() != declared.as_slice() {
            return Err(SignatureError::Key(format!(
                "trusted key `{}` does not match the envelope public key",
                self.key_id
            )));
        }
        let signature = signature_from_hex(&self.signature)?;
        let message = canonical_message(
            &self.algorithm,
            &self.key_id,
            &self.payload,
            &self.signed_at,
        )?;
        trusted
            .verify_strict(&message, &signature)
            .map_err(|_| SignatureError::Invalid("the signature does not verify".to_owned()))
    }

    /// Loads and validates a detached signature file.
    pub(crate) fn load(path: &Path) -> Result<Self, SignatureError> {
        check_not_symlink(path)?;
        let bytes = read_limited(path)?;
        let envelope: Self = serde_json::from_slice(&bytes)?;
        envelope.validate_shape()?;
        Ok(envelope)
    }

    /// Writes the envelope as pretty JSON.
    ///
    /// Existing files are refused unless `force` is set.
    pub(crate) fn save(&self, path: &Path, force: bool) -> Result<(), SignatureError> {
        write_new_file(path, &serde_json::to_vec_pretty(self)?, 0o644, force)
    }

    /// Validates every invariant that does not require a trusted key.
    fn validate_shape(&self) -> Result<(), SignatureError> {
        if self.schema_version != 1 {
            return Err(SignatureError::Invalid(format!(
                "unsupported signature schema version {}",
                self.schema_version
            )));
        }
        if self.format != SIGNATURE_FORMAT {
            return Err(SignatureError::Invalid(format!(
                "unsupported signature format `{}`",
                self.format
            )));
        }
        if self.algorithm != ALGORITHM {
            return Err(SignatureError::Invalid(format!(
                "unsupported signature algorithm `{}`",
                self.algorithm
            )));
        }
        if self.signed_at.is_empty() {
            return Err(SignatureError::Invalid(
                "the signature has no signed_at timestamp".to_owned(),
            ));
        }
        if self.key_id.len() != KEY_ID_PREFIX.len() + 64
            || !self.key_id.starts_with(KEY_ID_PREFIX)
            || !is_hex_64(&self.key_id[KEY_ID_PREFIX.len()..])
        {
            return Err(SignatureError::Invalid(
                "the signature key id is not `sha256:` plus 64 lowercase hex characters".to_owned(),
            ));
        }
        let public = hex_decode(&self.public_key)?;
        if public.len() != 32 {
            return Err(SignatureError::Invalid(
                "the signature public key must be exactly 32 bytes".to_owned(),
            ));
        }
        let public_array: [u8; 32] = public
            .as_slice()
            .try_into()
            .map_err(|_| SignatureError::Invalid("invalid public key length".to_owned()))?;
        if key_id_for(&public_array) != self.key_id {
            return Err(SignatureError::Invalid(
                "the signature key id does not match its public key".to_owned(),
            ));
        }
        signature_from_hex(&self.signature)?;
        self.payload.validate()
    }
}

/// Recomputes the exact bytes covered by a signature.
pub(crate) fn canonical_message(
    algorithm: &str,
    key_id: &str,
    payload: &SignaturePayload,
    signed_at: &str,
) -> Result<Vec<u8>, SignatureError> {
    if algorithm != ALGORITHM {
        return Err(SignatureError::Invalid(format!(
            "unsupported signature algorithm `{algorithm}`"
        )));
    }
    payload.validate()?;
    let mut message = Vec::new();
    message.extend_from_slice(DOMAIN);
    push_field(&mut message, "algorithm", algorithm)?;
    push_field(&mut message, "key_id", key_id)?;
    push_field(&mut message, "kind", payload.kind())?;
    match payload.kind() {
        "turn" => {
            push_field(
                &mut message,
                "turn_id",
                payload
                    .turn_id()
                    .ok_or_else(|| SignatureError::Invalid("missing turn_id".to_owned()))?,
            )?;
            push_field(
                &mut message,
                "digest_format",
                payload
                    .digest_format()
                    .ok_or_else(|| SignatureError::Invalid("missing digest_format".to_owned()))?,
            )?;
            push_field(
                &mut message,
                "digest",
                payload
                    .digest()
                    .ok_or_else(|| SignatureError::Invalid("missing digest".to_owned()))?,
            )?;
            push_field(
                &mut message,
                "entries",
                &payload
                    .entries()
                    .ok_or_else(|| SignatureError::Invalid("missing entries".to_owned()))?
                    .to_string(),
            )?;
        }
        "lifecycle" => {
            push_field(
                &mut message,
                "digest_format",
                payload
                    .digest_format()
                    .ok_or_else(|| SignatureError::Invalid("missing digest_format".to_owned()))?,
            )?;
            push_field(
                &mut message,
                "digest",
                payload
                    .digest()
                    .ok_or_else(|| SignatureError::Invalid("missing digest".to_owned()))?,
            )?;
            push_field(
                &mut message,
                "live_turns",
                &payload
                    .live_turns
                    .ok_or_else(|| SignatureError::Invalid("missing live_turns".to_owned()))?
                    .to_string(),
            )?;
            push_field(
                &mut message,
                "pruned_turns",
                &payload
                    .pruned_turns
                    .ok_or_else(|| SignatureError::Invalid("missing pruned_turns".to_owned()))?
                    .to_string(),
            )?;
        }
        "bundle" => {
            push_field(
                &mut message,
                "bundle_format",
                payload
                    .bundle_format
                    .as_deref()
                    .ok_or_else(|| SignatureError::Invalid("missing bundle_format".to_owned()))?,
            )?;
            push_field(
                &mut message,
                "bundle_version",
                &payload
                    .bundle_version
                    .ok_or_else(|| SignatureError::Invalid("missing bundle_version".to_owned()))?
                    .to_string(),
            )?;
            push_field(
                &mut message,
                "aggregate_digest",
                payload.aggregate_digest().ok_or_else(|| {
                    SignatureError::Invalid("missing aggregate_digest".to_owned())
                })?,
            )?;
            push_field(
                &mut message,
                "turns",
                &payload
                    .turns
                    .ok_or_else(|| SignatureError::Invalid("missing turns".to_owned()))?
                    .to_string(),
            )?;
            push_field(
                &mut message,
                "tombstones",
                &payload
                    .tombstones
                    .ok_or_else(|| SignatureError::Invalid("missing tombstones".to_owned()))?
                    .to_string(),
            )?;
        }
        other => {
            return Err(SignatureError::Invalid(format!(
                "unknown signature kind `{other}`"
            )));
        }
    }
    push_field(&mut message, "signed_at", signed_at)?;
    Ok(message)
}

/// Returns the current UTC time as RFC 3339 milliseconds.
pub(crate) fn now_rfc3339() -> String {
    let millis = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_millis())
        .unwrap_or(0);
    let millis = u64::try_from(millis).unwrap_or(u64::MAX);
    crate::acp::format_rfc3339_millis(millis)
        .unwrap_or_else(|| "1970-01-01T00:00:00.000Z".to_owned())
}

/// Signs a payload with a private key and writes a detached signature file.
pub(crate) fn sign_payload_to_file(
    payload: &SignaturePayload,
    key: &Path,
    out: &Path,
    force: bool,
) -> Result<SignatureEnvelope, SignatureError> {
    let key = KeyPair::load(key)?;
    let envelope = SignatureEnvelope::sign(payload.clone(), &key, now_rfc3339())?;
    envelope.save(out, force)?;
    Ok(envelope)
}

/// Runs `trace sign` for a turn or the full lifecycle state.
pub(crate) async fn run_sign(
    config: &crate::config::HarnessConfig,
    root: &Path,
    selection: crate::trace_verify::TraceSelection,
    include_pruned: bool,
    key: &Path,
    out: Option<PathBuf>,
    force: bool,
) -> Result<(), crate::app::CliError> {
    let payload =
        crate::trace_digest::build_signable(config, root, &selection, include_pruned).await?;
    let keypair = KeyPair::load(key)?;
    let out = out.unwrap_or_else(|| match &selection {
        crate::trace_verify::TraceSelection::Turn(turn_id) => {
            PathBuf::from(format!("{turn_id}.sig.json"))
        }
        crate::trace_verify::TraceSelection::All => PathBuf::from("lifecycle.sig.json"),
    });
    let envelope = SignatureEnvelope::sign(payload, &keypair, now_rfc3339())?;
    envelope.save(&out, force)?;
    println!("signed {}", envelope.payload().kind());
    println!("key id:    {}", envelope.key_id());
    println!("signature: {}", out.display());
    Ok(())
}

/// Generates a key pair and writes it to `out` plus `<out>.pub`.
pub(crate) fn run_keygen(out: &Path, force: bool) -> Result<(), SignatureError> {
    let key = KeyPair::generate()?;
    let public = key.save(out, force)?;
    println!("generated Ed25519 key pair");
    println!("private key: {} (mode 0600)", out.display());
    println!("public key:  {} (mode 0644)", public.display());
    println!("key id:      {}", key.key_id());
    Ok(())
}

/// Loads a private key and writes or prints its public key.
pub(crate) fn run_export_public(
    key: &Path,
    out: Option<&Path>,
    force: bool,
) -> Result<(), SignatureError> {
    KeyPair::load(key)?.export_public(out, force)
}

/// Returns the public-key companion path for a private key path.
pub(crate) fn public_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".pub");
    PathBuf::from(name)
}

fn key_id_for(public: &[u8; 32]) -> String {
    format!("{KEY_ID_PREFIX}{}", hex_encode(&Sha256::digest(public)))
}

fn signing_key_from_hex(value: &str) -> Result<SigningKey, SignatureError> {
    let bytes = hex_decode(value)?;
    let array: [u8; 32] = bytes
        .as_slice()
        .try_into()
        .map_err(|_| SignatureError::Key("the private key must be exactly 32 bytes".to_owned()))?;
    Ok(SigningKey::from_bytes(&array))
}

fn verifying_key_from_hex(value: &str) -> Result<VerifyingKey, SignatureError> {
    let bytes = hex_decode(value)?;
    let array: [u8; 32] = bytes
        .as_slice()
        .try_into()
        .map_err(|_| SignatureError::Key("the public key must be exactly 32 bytes".to_owned()))?;
    VerifyingKey::from_bytes(&array)
        .map_err(|error| SignatureError::Key(format!("invalid Ed25519 public key: {error}")))
}

fn signature_from_hex(value: &str) -> Result<Signature, SignatureError> {
    let bytes = hex_decode(value)?;
    let array: [u8; 64] = bytes.as_slice().try_into().map_err(|_| {
        SignatureError::Invalid("the signature must be exactly 64 bytes".to_owned())
    })?;
    Ok(Signature::from_bytes(&array))
}

fn push_field(out: &mut Vec<u8>, name: &str, value: &str) -> Result<(), SignatureError> {
    let name_len = u32::try_from(name.len())
        .map_err(|_| SignatureError::Invalid("canonical field name is too long".to_owned()))?;
    let value_len = u32::try_from(value.len())
        .map_err(|_| SignatureError::Invalid("canonical field value is too long".to_owned()))?;
    out.extend_from_slice(&name_len.to_be_bytes());
    out.extend_from_slice(name.as_bytes());
    out.extend_from_slice(&value_len.to_be_bytes());
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

fn require(value: Option<Option<&str>>, name: &str) -> Result<(), SignatureError> {
    match value {
        Some(Some(value)) if !value.is_empty() => Ok(()),
        _ => Err(SignatureError::Invalid(format!(
            "the signature requires `{name}`"
        ))),
    }
}

fn reject(values: &[Option<u64>]) -> Result<(), SignatureError> {
    if values.iter().any(Option::is_some) {
        return Err(SignatureError::Invalid(
            "the signature payload contains fields from another kind".to_owned(),
        ));
    }
    Ok(())
}

fn reject_str(values: &[&Option<String>]) -> Result<(), SignatureError> {
    if values.iter().any(|value| value.is_some()) {
        return Err(SignatureError::Invalid(
            "the signature payload contains fields from another kind".to_owned(),
        ));
    }
    Ok(())
}

fn require_sha256(value: &str, name: &str) -> Result<(), SignatureError> {
    if !is_hex_64(value) {
        return Err(SignatureError::Invalid(format!(
            "`{name}` must be 64 lowercase hex characters"
        )));
    }
    Ok(())
}

fn is_hex_64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn hex_encode(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn hex_decode(value: &str) -> Result<Vec<u8>, SignatureError> {
    if !value.len().is_multiple_of(2) {
        return Err(SignatureError::Invalid(
            "hex input has an odd length".to_owned(),
        ));
    }
    let mut out = Vec::with_capacity(value.len() / 2);
    for pair in value.as_bytes().as_chunks::<2>().0 {
        let high = hex_nibble(pair[0])?;
        let low = hex_nibble(pair[1])?;
        out.push((high << 4) | low);
    }
    Ok(out)
}

fn hex_nibble(byte: u8) -> Result<u8, SignatureError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(SignatureError::Invalid(
            "hex input contains a non-hex character".to_owned(),
        )),
    }
}

fn read_limited(path: &Path) -> Result<Vec<u8>, SignatureError> {
    let metadata = fs::metadata(path)?;
    if metadata.len() > MAX_FILE_BYTES {
        return Err(SignatureError::Key(format!(
            "`{}` is larger than the {MAX_FILE_BYTES}-byte key/signature limit",
            path.display()
        )));
    }
    Ok(fs::read(path)?)
}

fn check_not_symlink(path: &Path) -> Result<(), SignatureError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => Err(SignatureError::Key(format!(
            "`{}` must not be a symbolic link",
            path.display()
        ))),
        Ok(_) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(SignatureError::Io(error)),
    }
}

#[cfg(unix)]
fn check_owner_only(path: &Path) -> Result<(), SignatureError> {
    use std::os::unix::fs::PermissionsExt as _;
    let mode = fs::metadata(path)?.permissions().mode();
    if mode & 0o077 != 0 {
        return Err(SignatureError::Key(format!(
            "`{}` must be owner-only (mode 0600)",
            path.display()
        )));
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_owner_only(_path: &Path) -> Result<(), SignatureError> {
    Ok(())
}

fn write_new_file(path: &Path, bytes: &[u8], mode: u32, force: bool) -> Result<(), SignatureError> {
    check_not_symlink(path)?;
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.is_dir() {
                return Err(SignatureError::Key(format!(
                    "`{}` is a directory",
                    path.display()
                )));
            }
            if !force {
                return Err(SignatureError::Key(format!(
                    "`{}` already exists; pass --force to overwrite",
                    path.display()
                )));
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(SignatureError::Io(error)),
    }
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
        && !parent.exists()
    {
        fs::create_dir_all(parent)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
        }
    }
    let temp = temporary_path(path);
    let result = (|| {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(mode);
        }
        let mut file = options.open(&temp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temp, path)?;
        Ok::<(), SignatureError>(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result
}

fn temporary_path(path: &Path) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let mut name = path.as_os_str().to_owned();
    name.push(format!(".tmp-{}-{nanos}", std::process::id()));
    PathBuf::from(name)
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PrivateKeyFile {
    schema_version: u32,
    format: String,
    algorithm: String,
    key_id: String,
    public_key: String,
    private_key: String,
    created_at: String,
}

impl PrivateKeyFile {
    fn validate(&self) -> Result<(), SignatureError> {
        if self.schema_version != 1 {
            return Err(SignatureError::Key(format!(
                "unsupported private key schema version {}",
                self.schema_version
            )));
        }
        if self.format != KEY_FORMAT {
            return Err(SignatureError::Key(format!(
                "unsupported private key format `{}`",
                self.format
            )));
        }
        if self.algorithm != ALGORITHM {
            return Err(SignatureError::Key(format!(
                "unsupported private key algorithm `{}`",
                self.algorithm
            )));
        }
        if self.created_at.is_empty() {
            return Err(SignatureError::Key(
                "the private key has no creation timestamp".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PublicKeyFile {
    schema_version: u32,
    format: String,
    algorithm: String,
    key_id: String,
    public_key: String,
    created_at: String,
}

impl PublicKeyFile {
    fn validate(&self) -> Result<(), SignatureError> {
        if self.schema_version != 1 {
            return Err(SignatureError::Key(format!(
                "unsupported public key schema version {}",
                self.schema_version
            )));
        }
        if self.format != PUBLIC_KEY_FORMAT {
            return Err(SignatureError::Key(format!(
                "unsupported public key format `{}`",
                self.format
            )));
        }
        if self.algorithm != ALGORITHM {
            return Err(SignatureError::Key(format!(
                "unsupported public key algorithm `{}`",
                self.algorithm
            )));
        }
        if self.created_at.is_empty() {
            return Err(SignatureError::Key(
                "the public key has no creation timestamp".to_owned(),
            ));
        }
        let public = hex_decode(&self.public_key)?;
        let array: [u8; 32] = public
            .as_slice()
            .try_into()
            .map_err(|_| SignatureError::Key("the public key must be 32 bytes".to_owned()))?;
        if key_id_for(&array) != self.key_id {
            return Err(SignatureError::Key(
                "the public key file's key id does not match its key".to_owned(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_ID: AtomicU64 = AtomicU64::new(0);

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            let id = NEXT_ID.fetch_add(1, Ordering::SeqCst);
            let path = std::env::temp_dir()
                .join(format!("jessica-sign-{label}-{}-{id}", std::process::id()));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).expect("create temp dir");
            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn digest(byte: u8) -> String {
        format!("{byte:02x}").repeat(32)
    }

    fn turn_payload() -> SignaturePayload {
        SignaturePayload::turn("turn-1", "jessica.trace.digest.v1", digest(0x11), 12)
    }

    #[test]
    fn known_ed25519_vector_signs() {
        let seed = hex_decode("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60")
            .expect("seed");
        let seed: [u8; 32] = seed.try_into().expect("32-byte seed");
        let signing = SigningKey::from_bytes(&seed);
        let public = signing.verifying_key().to_bytes();
        assert_eq!(
            hex_encode(&public),
            "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a"
        );
        assert_eq!(
            hex_encode(&signing.sign(b"").to_bytes()),
            "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b"
        );
    }

    #[test]
    fn key_files_round_trip_and_private_file_is_owner_only() {
        let dir = TempDir::new("key-round-trip");
        let key = KeyPair::generate().expect("generate key");
        let private = dir.path.join("agent.key");
        let public = key.save(&private, false).expect("save key");
        assert_eq!(public, public_path(&private));

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(
                fs::metadata(&private)
                    .expect("private metadata")
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
            assert_eq!(
                fs::metadata(&public)
                    .expect("public metadata")
                    .permissions()
                    .mode()
                    & 0o777,
                0o644
            );
        }

        let loaded = KeyPair::load(&private).expect("load key");
        assert_eq!(loaded.key_id(), key.key_id());
        assert_eq!(loaded.public_key_hex(), key.public_key_hex());
        let store = TrustStore::from_public_key(&public).expect("trust public key");
        let envelope =
            SignatureEnvelope::sign(turn_payload(), &loaded, now_rfc3339()).expect("sign turn");
        envelope.verify(&store).expect("verify turn");

        let signature_path = dir.path.join("turn.sig.json");
        envelope
            .save(&signature_path, false)
            .expect("save signature");
        let loaded_envelope = SignatureEnvelope::load(&signature_path).expect("load signature");
        loaded_envelope
            .verify(&store)
            .expect("verify loaded signature");
    }

    #[test]
    fn save_refuses_overwrite_and_symlink() {
        let dir = TempDir::new("key-overwrite");
        let key = KeyPair::generate().expect("generate key");
        let private = dir.path.join("agent.key");
        key.save(&private, false).expect("first save");
        let error = key
            .save(&private, false)
            .expect_err("second save must fail");
        assert!(error.to_string().contains("already exists"), "{error}");
        key.save(&private, true).expect("force overwrite");

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let link = dir.path.join("linked.key");
            symlink(&private, &link).expect("symlink");
            let error = key.save(&link, true).expect_err("symlink must fail");
            assert!(error.to_string().contains("symbolic link"), "{error}");
        }
    }

    #[test]
    fn private_key_requires_owner_only_permissions() {
        let dir = TempDir::new("key-mode");
        let key = KeyPair::generate().expect("generate key");
        let private = dir.path.join("agent.key");
        key.save(&private, false).expect("save key");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            fs::set_permissions(&private, fs::Permissions::from_mode(0o644))
                .expect("set permissions");
            let error = KeyPair::load(&private).expect_err("mode 0644 must be rejected");
            assert!(error.to_string().contains("owner-only"), "{error}");
        }
    }

    #[test]
    fn tampering_with_any_signed_field_fails_verification() {
        let dir = TempDir::new("tamper");
        let key = KeyPair::generate().expect("generate key");
        let store = TrustStore::from_public_key(
            &key.save(&dir.path.join("agent.key"), false).expect("save"),
        )
        .expect("trust");
        let envelope = SignatureEnvelope::sign(turn_payload(), &key, now_rfc3339()).expect("sign");
        envelope.verify(&store).expect("baseline verifies");

        let mut bad_digest = envelope.clone();
        bad_digest.payload.digest = Some(digest(0x22));
        assert!(matches!(
            bad_digest.verify(&store),
            Err(SignatureError::Invalid(_))
        ));

        let mut bad_turn = envelope.clone();
        bad_turn.payload.turn_id = Some("turn-2".to_owned());
        assert!(matches!(
            bad_turn.verify(&store),
            Err(SignatureError::Invalid(_))
        ));

        let mut bad_time = envelope.clone();
        bad_time.signed_at = "2030-01-01T00:00:00.000Z".to_owned();
        assert!(matches!(
            bad_time.verify(&store),
            Err(SignatureError::Invalid(_))
        ));

        let mut bad_signature = envelope.clone();
        bad_signature.signature = "00".repeat(64);
        assert!(matches!(
            bad_signature.verify(&store),
            Err(SignatureError::Invalid(_))
        ));

        let mut bad_key_id = envelope.clone();
        bad_key_id.key_id = format!("{KEY_ID_PREFIX}{}", "0".repeat(64));
        assert!(matches!(
            bad_key_id.verify(&store),
            Err(SignatureError::Invalid(_))
        ));
    }

    #[test]
    fn an_untrusted_key_is_reported_separately() {
        let dir = TempDir::new("untrusted");
        let signer = KeyPair::generate().expect("signer");
        let other = KeyPair::generate().expect("other");
        let other_public = other
            .save(&dir.path.join("other.key"), false)
            .expect("save other");
        let store = TrustStore::from_public_key(&other_public).expect("trust other");
        let envelope =
            SignatureEnvelope::sign(turn_payload(), &signer, now_rfc3339()).expect("sign");
        assert!(matches!(
            envelope.verify(&store),
            Err(SignatureError::Untrusted(_))
        ));
    }

    #[test]
    fn unknown_fields_are_rejected() {
        let envelope = SignatureEnvelope::sign(
            turn_payload(),
            &KeyPair::generate().expect("key"),
            now_rfc3339(),
        )
        .expect("sign");
        let mut value = serde_json::to_value(&envelope).expect("json");
        value
            .as_object_mut()
            .expect("object")
            .insert("extra".to_owned(), serde_json::json!(true));
        let error = serde_json::from_value::<SignatureEnvelope>(value)
            .expect_err("unknown field must fail");
        assert!(error.to_string().contains("unknown field"), "{error}");
    }

    #[test]
    fn trust_dir_rejects_a_public_key_whose_key_id_does_not_match() {
        let dir = TempDir::new("duplicate-trust");
        let first = KeyPair::generate().expect("first");
        let second = KeyPair::generate().expect("second");
        let first_public = first
            .save(&dir.path.join("first.key"), false)
            .expect("save first");
        let first_file: PublicKeyFile =
            serde_json::from_slice(&fs::read(&first_public).expect("read first"))
                .expect("parse first");
        let second_file = PublicKeyFile {
            schema_version: 1,
            format: PUBLIC_KEY_FORMAT.to_owned(),
            algorithm: ALGORITHM.to_owned(),
            key_id: first_file.key_id.clone(),
            public_key: second.public_key_hex(),
            created_at: "2026-12-07T00:00:00.000Z".to_owned(),
        };
        fs::write(
            dir.path.join("conflict.pub"),
            serde_json::to_vec(&second_file).expect("json"),
        )
        .expect("write conflict");
        let error = TrustStore::from_dir(&dir.path).expect_err("mismatched key id must fail");
        assert!(
            error.to_string().contains("key id does not match"),
            "{error}"
        );
    }

    #[test]
    fn private_key_never_appears_in_envelopes_or_debug_output() {
        let key = KeyPair::generate().expect("key");
        let private_hex = hex_encode(&key.signing.to_bytes());
        let envelope = SignatureEnvelope::sign(
            SignaturePayload::lifecycle("jessica.trace.lifecycle.v1", digest(0x33), 3, 1),
            &key,
            now_rfc3339(),
        )
        .expect("sign");
        let json = serde_json::to_string(&envelope).expect("json");
        assert!(!json.contains(&private_hex));
        assert!(!format!("{:?}", key).contains(&private_hex));
        assert!(!format!("{:?}", envelope).contains(&private_hex));
    }
}
