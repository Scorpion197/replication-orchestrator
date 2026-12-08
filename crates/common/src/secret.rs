use std::{collections::HashMap, fmt};

use serde::Deserialize;

#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum SecretRef {
    Env { env: String },
    Inline(String),
}

impl fmt::Debug for SecretRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Env { env } => f.debug_struct("Env").field("env", env).finish(),
            Self::Inline(_) => f.write_str("Inline(<redacted>)"),
        }
    }
}

impl SecretRef {
    pub fn env(name: impl Into<String>) -> Self {
        Self::Env { env: name.into() }
    }

    pub fn describe(&self) -> String {
        match self {
            Self::Env { env } => format!("env:{env}"),
            Self::Inline(_) => "inline literal".to_owned(),
        }
    }
}

#[derive(Clone)]
pub struct Secret(String);

impl Secret {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(<redacted>)")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SecretError {
    #[error("secret {reference} is not set")]
    Missing { reference: String },
    #[error("inline secrets are not supported; use {{ env = \"VAR_NAME\" }}")]
    InlineRejected,
}

pub trait SecretResolver: Send + Sync + fmt::Debug + 'static {
    fn resolve(&self, reference: &SecretRef) -> Result<Secret, SecretError>;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct EnvSecrets;

impl SecretResolver for EnvSecrets {
    fn resolve(&self, reference: &SecretRef) -> Result<Secret, SecretError> {
        match reference {
            SecretRef::Env { env } => std::env::var(env)
                .map(Secret)
                .map_err(|_| SecretError::Missing { reference: reference.describe() }),
            SecretRef::Inline(_) => Err(SecretError::InlineRejected),
        }
    }
}

#[derive(Clone, Default)]
pub struct StaticSecrets(HashMap<String, String>);

impl StaticSecrets {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.0.insert(name.into(), value.into());
        self
    }
}

impl fmt::Debug for StaticSecrets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StaticSecrets").field("names", &self.0.keys().collect::<Vec<_>>()).finish()
    }
}

impl SecretResolver for StaticSecrets {
    fn resolve(&self, reference: &SecretRef) -> Result<Secret, SecretError> {
        match reference {
            SecretRef::Env { env } => self
                .0
                .get(env)
                .map(|v| Secret(v.clone()))
                .ok_or_else(|| SecretError::Missing { reference: reference.describe() }),
            SecretRef::Inline(_) => Err(SecretError::InlineRejected),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_never_reveals_values() {
        let secret = Secret::new("hunter2");
        assert!(!format!("{secret:?}").contains("hunter2"));
        let inline = SecretRef::Inline("hunter2".into());
        assert!(!format!("{inline:?}").contains("hunter2"));
        assert!(!inline.describe().contains("hunter2"));
    }

    #[test]
    fn static_resolution() {
        let r = StaticSecrets::new().with("A", "x");
        assert_eq!(r.resolve(&SecretRef::env("A")).unwrap().expose(), "x");
        assert!(matches!(r.resolve(&SecretRef::env("B")), Err(SecretError::Missing { .. })));
        assert_eq!(
            r.resolve(&SecretRef::Inline("x".into())).unwrap_err(),
            SecretError::InlineRejected
        );
    }
}
