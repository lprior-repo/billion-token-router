use anyhow::{Context, Result, ensure};
use serde::{Serialize, de::DeserializeOwned};
use std::{fs, path::Path, time::Duration};

pub struct Http(ureq::Agent);
impl Http {
    pub fn new() -> Self {
        Self(
            ureq::Agent::config_builder()
                .timeout_global(Some(Duration::from_secs(10)))
                .build()
                .into(),
        )
    }
    pub fn get(&self, url: &str) -> Result<String> {
        Ok(self
            .0
            .get(url)
            .header("User-Agent", "ai-deals/2.0")
            .call()?
            .body_mut()
            .with_config()
            .limit(12_000_000)
            .read_to_string()?)
    }
}

pub fn load<T: DeserializeOwned + Default>(dir: &Path, name: &str) -> Result<T> {
    let path = dir.join(name);
    if !path.try_exists()? {
        return Ok(T::default());
    }
    ensure!(path.metadata()?.len() <= 12_000_000, "oversized {name}");
    serde_json::from_slice(&fs::read(path)?).with_context(|| format!("reading {name}"))
}

pub fn save(dir: &Path, name: &str, value: &impl Serialize) -> Result<()> {
    let tmp = dir.join(format!("{name}.new"));
    fs::write(&tmp, serde_json::to_vec_pretty(value)?)?;
    Ok(fs::rename(tmp, dir.join(name))?)
}
