//! What environment a job may carry. The caller's environment is never stored as-is:
//! only allowlisted names survive, and explicit overrides that look like credentials are
//! refused unless the operator opts in. Jobs may run on shared hosts; secrets must not
//! reach the job store, spec files or logs by accident.

use anyhow::{bail, Result};
use std::collections::BTreeMap;

/// Names a job inherits from its caller unless configuration says otherwise.
/// A trailing `*` matches a prefix (`LC_*`).
pub const DEFAULT_ALLOW: &[&str] = &[
    "PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG", "LC_*", "TERM", "TMPDIR", "TZ",
];

#[derive(Debug, Clone)]
pub struct EnvPolicy {
    allow: Vec<String>,
    allow_secrets: bool,
}

impl Default for EnvPolicy {
    fn default() -> Self {
        Self::new(&[], false)
    }
}

impl EnvPolicy {
    /// `extra` extends the default allowlist; `allow_secrets` lets explicit
    /// credential-shaped overrides through (for hosts trusted with credentials).
    pub fn new(extra: &[String], allow_secrets: bool) -> Self {
        let mut allow: Vec<String> = DEFAULT_ALLOW.iter().map(|s| s.to_string()).collect();
        allow.extend(extra.iter().cloned());
        Self {
            allow,
            allow_secrets,
        }
    }

    pub fn allows(&self, name: &str) -> bool {
        self.allow
            .iter()
            .any(|pattern| match pattern.strip_suffix('*') {
                Some(prefix) => name.starts_with(prefix),
                None => pattern == name,
            })
    }

    /// Keep only allowlisted names from an inherited (caller-captured) environment.
    /// Credential-shaped values are dropped even under an allowlisted name.
    pub fn filter_inherited(&self, env: BTreeMap<String, String>) -> BTreeMap<String, String> {
        env.into_iter()
            .filter(|(k, v)| self.allows(k) && (self.allow_secrets || !looks_secret(k, v)))
            .collect()
    }

    /// Whether an environment this policy let through holds a credential-shaped value.
    pub fn carries_secrets(&self, env: &BTreeMap<String, String>) -> bool {
        self.allow_secrets && env.iter().any(|(k, v)| looks_secret(k, v))
    }

    /// Explicit overrides are deliberate, so they are not allowlisted, but a
    /// credential-shaped one is refused unless secrets are allowed.
    pub fn check_override(&self, name: &str, value: &str) -> Result<()> {
        if !self.allow_secrets && looks_secret(name, value) {
            bail!(
                "environment override {name} looks like a credential and was refused; \
                 jobs must not carry secrets unless the daemon sets allow_secret_env"
            );
        }
        Ok(())
    }
}

const SECRET_NAME_PARTS: &[&str] = &[
    "KEY",
    "TOKEN",
    "SECRET",
    "PASSWORD",
    "PASSWD",
    "CREDENTIAL",
    "AUTH",
    "COOKIE",
    "SESSION",
    "PRIVATE",
];
const SECRET_VALUE_PREFIXES: &[&str] = &[
    "ghp_",
    "gho_",
    "ghs_",
    "ghu_",
    "github_pat_",
    "glpat-",
    "sk-",
    "xoxa-",
    "xoxb-",
    "xoxp-",
    "AKIA",
    "ASIA",
    "-----BEGIN",
    "eyJ",
];

/// Heuristic: a credential-like name, a known token prefix, or a long high-entropy value.
pub fn looks_secret(name: &str, value: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    if SECRET_NAME_PARTS.iter().any(|p| upper.contains(p)) && !value.is_empty() {
        return true;
    }
    let v = value.trim();
    if SECRET_VALUE_PREFIXES.iter().any(|p| v.starts_with(p)) && v.len() >= 16 {
        return true;
    }
    v.len() >= 32 && !v.contains(['/', ' ', ':']) && entropy_bits_per_char(v) >= 4.0
}

fn entropy_bits_per_char(s: &str) -> f64 {
    let mut counts = [0u32; 256];
    for b in s.bytes() {
        counts[b as usize] += 1;
    }
    let n = s.len() as f64;
    counts
        .iter()
        .filter(|c| **c > 0)
        .map(|c| {
            let p = *c as f64 / n;
            -p * p.log2()
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inherited_env_keeps_only_allowlisted_names() {
        let p = EnvPolicy::new(&["NODE_OPTIONS".into()], false);
        let env = BTreeMap::from([
            ("PATH".into(), "/usr/bin".into()),
            ("LC_ALL".into(), "C".into()),
            ("NODE_OPTIONS".into(), "--max-old-space-size=8192".into()),
            ("EDITOR".into(), "vi".into()),
            ("OPENAI_API_KEY".into(), "sk-live-abcdefghijklmnop".into()),
        ]);
        let kept: Vec<_> = p.filter_inherited(env).into_keys().collect();
        assert_eq!(kept, ["LC_ALL", "NODE_OPTIONS", "PATH"]);
    }

    #[test]
    fn credential_shapes_are_detected() {
        assert!(looks_secret("GITHUB_TOKEN", "x"));
        assert!(looks_secret("X", "ghp_0123456789abcdefghij"));
        assert!(looks_secret("X", "AKIAABCDEFGHIJKLMNOP"));
        assert!(looks_secret("X", "Zx8Qp3Lr9Vw2Nk7Ty5Hb1Mc6Fd4Gs0Je"));
        assert!(!looks_secret(
            "PATH",
            "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
        ));
        assert!(!looks_secret("LANG", "en_US.UTF-8"));
        assert!(!looks_secret("NODE_OPTIONS", "--max-old-space-size=8192"));
    }

    #[test]
    fn secret_overrides_are_refused_unless_allowed() {
        assert!(EnvPolicy::default()
            .check_override("API_TOKEN", "abc")
            .is_err());
        assert!(EnvPolicy::default().check_override("FOO", "bar").is_ok());
        assert!(EnvPolicy::new(&[], true)
            .check_override("API_TOKEN", "abc")
            .is_ok());
    }
}
