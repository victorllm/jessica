//! Detached turn-set manifests for portable evidence bundles.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Identifier of the manifest document.
pub(crate) const MANIFEST_FORMAT: &str = "jessica.trace.manifest.v1";
/// Identifier of the turn-set digest encoding.
pub(crate) const TURN_SET_FORMAT: &str = "jessica.trace.turnset.v1";
/// Maximum accepted manifest size.
const MAX_MANIFEST_BYTES: u64 = 16 * 1024 * 1024;

/// One live turn in a manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ManifestTurn {
    /// Turn identifier.
    pub(crate) turn_id: String,
    /// Canonical lowercase SHA-256 digest.
    pub(crate) digest: String,
}

/// One tombstone in a manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ManifestTombstone {
    /// Removed turn identifier.
    pub(crate) turn_id: String,
    /// `pruned` or `forgotten`.
    pub(crate) kind: String,
    /// Original turn digest.
    pub(crate) original_digest: String,
}

/// Detached manifest document.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TraceManifest {
    /// Structure version.
    pub(crate) schema_version: u32,
    /// Document identifier.
    pub(crate) format: String,
    /// Creation timestamp.
    pub(crate) created_at: String,
    /// Selection label; always `all` in v1.
    pub(crate) selection: String,
    /// Bundle aggregate digest bound by this manifest.
    pub(crate) bundle_aggregate_digest: String,
    /// Live turns sorted by turn id.
    pub(crate) turns: Vec<ManifestTurn>,
    /// Tombstones sorted by turn id.
    pub(crate) tombstones: Vec<ManifestTombstone>,
    /// Digest of the sorted turn set.
    pub(crate) turn_set_digest: String,
}

/// Bundle-side manifest comparison result.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct ManifestVerification {
    /// Declared turn-set digest.
    pub(crate) declared_turn_set_digest: String,
    /// Recomputer turn-set digest from the bundle.
    pub(crate) computed_turn_set_digest: String,
    /// Whether the bundle aggregate matched the manifest.
    pub(crate) aggregate_matches: bool,
    /// Manifest turns absent from the bundle.
    pub(crate) missing_turns: Vec<String>,
    /// Bundle turns absent from the manifest.
    pub(crate) extra_turns: Vec<String>,
    /// Turns whose digests differ.
    pub(crate) mismatched_turns: Vec<String>,
    /// Manifest tombstones absent from the bundle.
    pub(crate) missing_tombstones: Vec<String>,
    /// Bundle tombstones absent from the manifest.
    pub(crate) extra_tombstones: Vec<String>,
    /// Tombstones whose kind or original digest differs.
    pub(crate) mismatched_tombstones: Vec<String>,
    /// Whether the declared turn-set digest matched the computed one.
    pub(crate) turn_set_matches: bool,
}

impl ManifestVerification {
    /// Returns whether every comparison passed.
    #[allow(dead_code)] // used by the bundle verifier and manifest unit tests.
    pub(crate) fn is_ok(&self) -> bool {
        self.aggregate_matches
            && self.turn_set_matches
            && self.missing_turns.is_empty()
            && self.extra_turns.is_empty()
            && self.mismatched_turns.is_empty()
            && self.missing_tombstones.is_empty()
            && self.extra_tombstones.is_empty()
            && self.mismatched_tombstones.is_empty()
    }
}

impl TraceManifest {
    /// Builds and validates a manifest, sorting both lists.
    pub(crate) fn new(
        bundle_aggregate_digest: String,
        created_at: String,
        mut turns: Vec<ManifestTurn>,
        mut tombstones: Vec<ManifestTombstone>,
    ) -> Result<Self, String> {
        turns.sort_by(|left, right| left.turn_id.cmp(&right.turn_id));
        tombstones.sort_by(|left, right| left.turn_id.cmp(&right.turn_id));
        let turn_set_digest = turn_set_digest(&turns, &tombstones)?;
        let manifest = Self {
            schema_version: 1,
            format: MANIFEST_FORMAT.to_owned(),
            created_at,
            selection: "all".to_owned(),
            bundle_aggregate_digest,
            turns,
            tombstones,
            turn_set_digest,
        };
        manifest.validate()?;
        Ok(manifest)
    }

    /// Loads and validates a manifest file.
    pub(crate) fn load(path: &Path) -> Result<Self, String> {
        let metadata = std::fs::metadata(path)
            .map_err(|error| format!("manifest `{}` cannot be read: {error}", path.display()))?;
        if metadata.len() > MAX_MANIFEST_BYTES {
            return Err(format!(
                "manifest `{}` exceeds the {MAX_MANIFEST_BYTES}-byte limit",
                path.display()
            ));
        }
        let bytes = std::fs::read(path)
            .map_err(|error| format!("manifest `{}` cannot be read: {error}", path.display()))?;
        let manifest: Self = serde_json::from_slice(&bytes)
            .map_err(|error| format!("manifest `{}` is not valid JSON: {error}", path.display()))?;
        manifest.validate()?;
        Ok(manifest)
    }

    /// Serializes the manifest with a trailing newline.
    pub(crate) fn to_bytes(&self) -> Result<Vec<u8>, String> {
        let mut bytes = serde_json::to_vec_pretty(self)
            .map_err(|error| format!("manifest serialization failed: {error}"))?;
        bytes.push(b'\n');
        Ok(bytes)
    }

    /// Validates structure, ordering, digest shapes, and the turn-set digest.
    fn validate(&self) -> Result<(), String> {
        if self.schema_version != 1 {
            return Err(format!(
                "unsupported manifest schema version {}",
                self.schema_version
            ));
        }
        if self.format != MANIFEST_FORMAT {
            return Err(format!("unsupported manifest format `{}`", self.format));
        }
        if self.selection != "all" {
            return Err(format!(
                "unsupported manifest selection `{}`",
                self.selection
            ));
        }
        if self.created_at.is_empty() {
            return Err("manifest has no created_at timestamp".to_owned());
        }
        require_sha256("bundle_aggregate_digest", &self.bundle_aggregate_digest)?;
        require_sha256("turn_set_digest", &self.turn_set_digest)?;
        validate_parts(&self.turns, &self.tombstones)?;
        let computed = turn_set_digest(&self.turns, &self.tombstones)?;
        if computed != self.turn_set_digest {
            return Err(format!(
                "manifest turn_set_digest {} does not match its contents {computed}",
                self.turn_set_digest
            ));
        }
        Ok(())
    }

    /// Compares this manifest with a bundle's aggregate and turn set.
    pub(crate) fn verify(
        &self,
        bundle_aggregate: &str,
        turns: &[ManifestTurn],
        tombstones: &[ManifestTombstone],
    ) -> ManifestVerification {
        let computed_digest = turn_set_digest(turns, tombstones).unwrap_or_default();
        let manifest_turns: BTreeMap<&str, &str> = self
            .turns
            .iter()
            .map(|turn| (turn.turn_id.as_str(), turn.digest.as_str()))
            .collect();
        let bundle_turns: BTreeMap<&str, &str> = turns
            .iter()
            .map(|turn| (turn.turn_id.as_str(), turn.digest.as_str()))
            .collect();
        let mut missing_turns = Vec::new();
        let mut mismatched_turns = Vec::new();
        for (turn_id, digest) in &manifest_turns {
            match bundle_turns.get(turn_id) {
                None => missing_turns.push((*turn_id).to_owned()),
                Some(other) if other != digest => mismatched_turns.push((*turn_id).to_owned()),
                Some(_) => {}
            }
        }
        let extra_turns = bundle_turns
            .keys()
            .filter(|turn_id| !manifest_turns.contains_key(*turn_id))
            .map(|turn_id| (*turn_id).to_owned())
            .collect::<Vec<_>>();

        let manifest_tombstones: BTreeMap<&str, (&str, &str)> = self
            .tombstones
            .iter()
            .map(|tombstone| {
                (
                    tombstone.turn_id.as_str(),
                    (tombstone.kind.as_str(), tombstone.original_digest.as_str()),
                )
            })
            .collect();
        let bundle_tombstones: BTreeMap<&str, (&str, &str)> = tombstones
            .iter()
            .map(|tombstone| {
                (
                    tombstone.turn_id.as_str(),
                    (tombstone.kind.as_str(), tombstone.original_digest.as_str()),
                )
            })
            .collect();
        let mut missing_tombstones = Vec::new();
        let mut mismatched_tombstones = Vec::new();
        for (turn_id, value) in &manifest_tombstones {
            match bundle_tombstones.get(turn_id) {
                None => missing_tombstones.push((*turn_id).to_owned()),
                Some(other) if other != value => mismatched_tombstones.push((*turn_id).to_owned()),
                Some(_) => {}
            }
        }
        let extra_tombstones = bundle_tombstones
            .keys()
            .filter(|turn_id| !manifest_tombstones.contains_key(*turn_id))
            .map(|turn_id| (*turn_id).to_owned())
            .collect::<Vec<_>>();

        ManifestVerification {
            declared_turn_set_digest: self.turn_set_digest.clone(),
            computed_turn_set_digest: computed_digest.clone(),
            aggregate_matches: bundle_aggregate == self.bundle_aggregate_digest,
            missing_turns,
            extra_turns,
            mismatched_turns,
            missing_tombstones,
            extra_tombstones,
            mismatched_tombstones,
            turn_set_matches: computed_digest == self.turn_set_digest,
        }
    }
}

/// Computes `jessica.trace.turnset.v1` over sorted turns and tombstones.
pub(crate) fn turn_set_digest(
    turns: &[ManifestTurn],
    tombstones: &[ManifestTombstone],
) -> Result<String, String> {
    let live_len =
        u32::try_from(turns.len()).map_err(|_| "manifest has too many live turns".to_owned())?;
    let tombstone_len = u32::try_from(tombstones.len())
        .map_err(|_| "manifest has too many tombstones".to_owned())?;
    let mut bytes = Vec::new();
    bytes.extend_from_slice(TURN_SET_FORMAT.as_bytes());
    bytes.push(0);
    bytes.extend_from_slice(&live_len.to_be_bytes());
    for turn in turns {
        push_field(&mut bytes, &turn.turn_id);
        push_field(&mut bytes, &turn.digest);
    }
    bytes.extend_from_slice(&tombstone_len.to_be_bytes());
    for tombstone in tombstones {
        push_field(&mut bytes, &tombstone.turn_id);
        push_field(&mut bytes, &tombstone.kind);
        push_field(&mut bytes, &tombstone.original_digest);
    }
    Ok(hex(&Sha256::digest(&bytes)))
}

fn validate_parts(turns: &[ManifestTurn], tombstones: &[ManifestTombstone]) -> Result<(), String> {
    let mut previous = None;
    for turn in turns {
        require_text("turn_id", &turn.turn_id)?;
        require_sha256("turn digest", &turn.digest)?;
        if let Some(previous) = previous {
            if previous == turn.turn_id.as_str() {
                return Err(format!("duplicate turn `{}`", turn.turn_id));
            }
            if previous > turn.turn_id.as_str() {
                return Err("manifest turns are not sorted by turn id".to_owned());
            }
        }
        previous = Some(turn.turn_id.as_str());
    }
    let mut previous = None;
    for tombstone in tombstones {
        require_text("tombstone turn_id", &tombstone.turn_id)?;
        if !matches!(tombstone.kind.as_str(), "pruned" | "forgotten") {
            return Err(format!(
                "tombstone `{}` has invalid kind `{}`",
                tombstone.turn_id, tombstone.kind
            ));
        }
        require_sha256("tombstone original_digest", &tombstone.original_digest)?;
        if let Some(previous) = previous {
            if previous == tombstone.turn_id.as_str() {
                return Err(format!("duplicate tombstone `{}`", tombstone.turn_id));
            }
            if previous > tombstone.turn_id.as_str() {
                return Err("manifest tombstones are not sorted by turn id".to_owned());
            }
        }
        previous = Some(tombstone.turn_id.as_str());
        if turns
            .binary_search_by(|turn| turn.turn_id.as_str().cmp(tombstone.turn_id.as_str()))
            .is_ok()
        {
            return Err(format!(
                "turn `{}` appears as both live and tombstoned",
                tombstone.turn_id
            ));
        }
    }
    Ok(())
}

fn push_field(out: &mut Vec<u8>, value: &str) {
    let len = u32::try_from(value.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(value.as_bytes());
}

fn require_text(name: &str, value: &str) -> Result<(), String> {
    if value.trim().is_empty() {
        return Err(format!("{name} must not be empty"));
    }
    Ok(())
}

fn require_sha256(name: &str, value: &str) -> Result<(), String> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(format!("{name} must be 64 lowercase hex characters"));
    }
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn turn(id: &str, byte: u8) -> ManifestTurn {
        ManifestTurn {
            turn_id: id.to_owned(),
            digest: format!("{byte:02x}").repeat(32),
        }
    }

    #[test]
    fn turn_set_digest_is_order_independent_after_sorting() {
        let manifest = TraceManifest::new(
            "11".repeat(32),
            "2026-12-08T00:00:00Z".to_owned(),
            vec![turn("b", 0x22), turn("a", 0x11)],
            Vec::new(),
        )
        .expect("manifest");
        assert_eq!(manifest.turns[0].turn_id, "a");
        let first = manifest.turn_set_digest.clone();
        let manifest = TraceManifest::new(
            "11".repeat(32),
            "2026-12-08T00:00:00Z".to_owned(),
            vec![turn("a", 0x11), turn("b", 0x22)],
            Vec::new(),
        )
        .expect("manifest");
        assert_eq!(manifest.turn_set_digest, first);
    }

    #[test]
    fn manifest_rejects_duplicates_and_wrong_digests() {
        assert!(
            TraceManifest::new(
                "11".repeat(32),
                "now".to_owned(),
                vec![turn("a", 0x11), turn("a", 0x22)],
                Vec::new()
            )
            .is_err()
        );
        assert!(
            TraceManifest::new(
                "11".repeat(32),
                "now".to_owned(),
                vec![ManifestTurn {
                    turn_id: "a".to_owned(),
                    digest: "not-hex".to_owned(),
                }],
                Vec::new()
            )
            .is_err()
        );
    }

    #[test]
    fn verification_reports_missing_extra_and_mismatched_turns() {
        let manifest = TraceManifest::new(
            "11".repeat(32),
            "now".to_owned(),
            vec![turn("a", 0x11), turn("b", 0x22)],
            Vec::new(),
        )
        .expect("manifest");
        let result = manifest.verify(&"11".repeat(32), &[turn("a", 0x11), turn("c", 0x33)], &[]);
        assert!(!result.is_ok());
        assert_eq!(result.missing_turns, vec!["b".to_owned()]);
        assert_eq!(result.extra_turns, vec!["c".to_owned()]);
        assert!(result.aggregate_matches);
    }
}
