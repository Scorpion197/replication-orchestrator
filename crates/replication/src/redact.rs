use std::fmt;

use ro_common::Secret;

pub const REDACTED: &str = "<redacted>";

#[derive(Clone, Default)]
pub struct Redactor {
    secrets: Vec<String>,
}

impl fmt::Debug for Redactor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Redactor").field("secrets", &self.secrets.len()).finish()
    }
}

impl Redactor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&mut self, secret: &Secret) {
        let value = secret.expose();
        if !value.is_empty() && !self.secrets.iter().any(|s| s == value) {
            self.secrets.push(value.to_owned());
            self.secrets.sort_by_key(|s| std::cmp::Reverse(s.len()));
        }
    }

    pub fn redact(&self, text: &str) -> String {
        let mut out = text.to_owned();
        for secret in &self.secrets {
            if out.contains(secret.as_str()) {
                out = out.replace(secret.as_str(), REDACTED);
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_all_occurrences() {
        let mut r = Redactor::new();
        r.add(&Secret::new("pw"));
        r.add(&Secret::new("pw-long"));
        r.add(&Secret::new(""));
        assert_eq!(r.redact("a pw-long b pw c"), "a <redacted> b <redacted> c");
        assert!(!format!("{r:?}").contains("pw"));
    }
}
