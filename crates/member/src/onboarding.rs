use std::io::{Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::Duration;

use sha2::{Digest, Sha256};

use crate::platform::{Platform, Sent, LONGEST_THROTTLE};
use crate::settings::Key;

pub const TOKEN_REFUSED: &str = "the platform refused the onboarding token: it is spent, expired or not this node's, so the node stops; ask the administrator for a new startup script (onboard-node)";

#[derive(Debug, PartialEq, Eq)]
pub enum Unclaimed {
    TokenRefused,
    Refused(String),
}

pub fn key_sha256(key: &Key) -> String {
    Sha256::digest(key.expose().as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

pub fn key_file(data: &Path, node: &str) -> PathBuf {
    data.join(format!("{node}.key"))
}

pub fn own_key(data: &Path, node: &str) -> Result<Key, String> {
    crate::records::own_dir(data)?;
    let path = key_file(data, node);
    match std::fs::symlink_metadata(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => match make_key(data, &path)? {
            Some(key) => Ok(key),
            None => own_key(data, node),
        },
        Err(e) => Err(format!(
            "WINDLET_NODE_MEMBER_DATA: the node's key {} cannot be read: {e}",
            path.display()
        )),
        Ok(m) if !m.is_file() => Err(format!(
            "WINDLET_NODE_MEMBER_DATA: {} is not the node's key, a file the node made: remove it",
            path.display()
        )),
        Ok(m) if m.uid() != rustix::process::geteuid().as_raw() => Err(format!(
            "WINDLET_NODE_MEMBER_DATA: the node's key {} belongs to another user: run the node as the user that made it",
            path.display()
        )),
        Ok(m) if m.mode() & 0o777 != 0o600 => Err(format!(
            "WINDLET_NODE_MEMBER_DATA: the node's key {} is mode {:o}, not 0600: others could read it; chmod 600 it",
            path.display(),
            m.mode() & 0o777
        )),
        Ok(_) => {
            let text = std::fs::read_to_string(&path).map_err(|e| {
                format!(
                    "WINDLET_NODE_MEMBER_DATA: the node's key {} cannot be read: {e}",
                    path.display()
                )
            })?;
            let key = text.trim();
            if key.len() != 64 || !key.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
                return Err(format!(
                    "WINDLET_NODE_MEMBER_DATA: {} is not a key the node made: remove it, and ask the administrator for a new startup script",
                    path.display()
                ));
            }
            Ok(Key::new(key))
        }
    }
}

fn make_key(data: &Path, path: &Path) -> Result<Option<Key>, String> {
    let cannot = |e: std::io::Error| {
        format!(
            "WINDLET_NODE_MEMBER_DATA: the node cannot make its key in {}: {e}",
            data.display()
        )
    };
    let mut bytes = [0u8; 32];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut f| f.read_exact(&mut bytes))
        .map_err(|e| format!("the node cannot make its key: /dev/urandom cannot be read: {e}"))?;
    let key: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    let partial = path.with_extension(format!("key.{}.partial", uuid::Uuid::new_v4().simple()));
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&partial)
        .map_err(cannot)?;
    if let Err(e) = file.write_all(key.as_bytes()).and_then(|()| file.sync_all()) {
        let _ = std::fs::remove_file(&partial);
        return Err(cannot(e));
    }
    let linked = std::fs::hard_link(&partial, path);
    let _ = std::fs::remove_file(&partial);
    match linked {
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Ok(None),
        linked => linked.map_err(cannot)?,
    }
    std::fs::File::open(data).and_then(|d| d.sync_all()).map_err(cannot)?;
    Ok(Some(Key::new(key)))
}

pub async fn claim(platform: &Platform, token: &Key, retry_after: Duration) -> Result<(), Unclaimed> {
    let mut wait = retry_after;
    loop {
        match platform.claim_onboarding(token).await {
            Sent::Accepted => return Ok(()),
            Sent::Refused { status: 401, .. } => return Err(Unclaimed::TokenRefused),
            Sent::Throttled(after) => {
                let after = after.map_or(wait, |a| a.max(wait)).min(LONGEST_THROTTLE);
                wait = (wait * 2).min(LONGEST_THROTTLE);
                tracing::warn!(
                    "the platform asked the node to slow down; it claims its onboarding again in {} s",
                    after.as_secs_f32()
                );
                tokio::time::sleep(after).await;
            }
            sent if sent.again_later() => {
                tracing::warn!(
                    "the onboarding claim was not confirmed ({sent}); the node claims it again in {} s",
                    wait.as_secs_f32()
                );
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(LONGEST_THROTTLE);
            }
            sent => return Err(Unclaimed::Refused(sent.to_string())),
        }
    }
}
