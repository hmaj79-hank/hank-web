use serde::{Deserialize, Serialize};
use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
};

#[derive(Clone, Serialize, Deserialize)]
pub struct MessageEntry {
    pub role: String,
    pub content: String,
    pub timestamp: u64,
}

pub fn default_path() -> PathBuf {
    PathBuf::from("/home/jg/.openclaw/workspace/hank-rest/messages.jsonl")
}

pub fn ensure_parent(path: &Path) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    Ok(())
}

pub fn load_messages(path: &Path, max: usize) -> std::io::Result<Vec<MessageEntry>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut entries = Vec::new();
    for line in reader.lines() {
        if let Ok(line) = line {
            if line.trim().is_empty() {
                continue;
            }
            if let Ok(entry) = serde_json::from_str::<MessageEntry>(&line) {
                entries.push(entry);
            }
        }
    }
    if entries.len() > max {
        let start = entries.len() - max;
        Ok(entries[start..].to_vec())
    } else {
        Ok(entries)
    }
}

pub fn append_message(path: &Path, entry: &MessageEntry) -> std::io::Result<()> {
    ensure_parent(path)?;
    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    let line = serde_json::to_string(entry)?;
    writeln!(file, "{}", line)?;
    Ok(())
}
