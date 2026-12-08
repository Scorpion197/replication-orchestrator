use std::fmt;

use serde::{Deserialize, Serialize};

pub const MAX_PIPELINE_ID_LEN: usize = 63;

pub const MAX_ETL_PIPELINE_ID_LEN: usize = 28;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct IdError(String);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PipelineId(String);

impl PipelineId {
    pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
        let value = value.into();
        let valid_chars = value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_');
        let valid_start =
            value.bytes().next().is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
        if value.len() > MAX_PIPELINE_ID_LEN || !valid_chars || !valid_start {
            return Err(IdError(format!(
                "invalid pipeline id {value:?}: expected 1-{MAX_PIPELINE_ID_LEN} characters of \
                 [a-z0-9_-], starting with a letter or digit"
            )));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for PipelineId {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<PipelineId> for String {
    fn from(value: PipelineId) -> Self {
        value.0
    }
}

impl fmt::Display for PipelineId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct EtlPipelineId(String);

impl EtlPipelineId {
    pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= MAX_ETL_PIPELINE_ID_LEN
            && value.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        if !valid {
            return Err(IdError(format!(
                "invalid ETL pipeline id {value:?}: expected 1-{MAX_ETL_PIPELINE_ID_LEN} \
                 characters of [a-z0-9_] (upstream replication slot naming constraint)"
            )));
        }
        Ok(Self(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn apply_slot_name(&self) -> String {
        format!("supabase_etl_apply_{}", self.0)
    }
}

impl TryFrom<String> for EtlPipelineId {
    type Error = IdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<EtlPipelineId> for String {
    fn from(value: EtlPipelineId) -> Self {
        value.0
    }
}

impl fmt::Display for EtlPipelineId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RunId(pub u64);

impl fmt::Display for RunId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pipeline_id_rules() {
        for ok in ["orders", "a", "orders-eu_1", "0abc"] {
            assert!(PipelineId::new(ok).is_ok(), "{ok}");
        }
        for bad in ["", "Orders", "-x", "_x", "a b", "a.b", &"x".repeat(64)] {
            assert!(PipelineId::new(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn etl_id_rules() {
        for ok in ["orders", "ro_orders_1", &"x".repeat(28)] {
            assert!(EtlPipelineId::new(ok).is_ok(), "{ok}");
        }
        for bad in ["", "Orders", "a-b", &"x".repeat(29)] {
            assert!(EtlPipelineId::new(bad).is_err(), "{bad}");
        }
        assert_eq!(
            EtlPipelineId::new("ro_orders").unwrap().apply_slot_name(),
            "supabase_etl_apply_ro_orders"
        );
    }
}
