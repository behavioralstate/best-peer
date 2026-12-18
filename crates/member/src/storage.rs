use std::io::{Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures::StreamExt;
use sha2::Digest;

use crate::settings::Cleartext;

pub const MOST_ENTRIES: usize = 100_000;
pub const MOST_LISTED: usize = 1_000;
pub const LONGEST_LISTED_PATH: usize = 256;
const FILE_MODE: u32 = 0o644;
const DIR_MODE: u32 = 0o755;
const FILE_CHUNK: usize = 1 << 20;

#[derive(Debug, PartialEq, Eq)]
pub enum NotFetched {
    Refused,
    NotAllowed,
    Answered(u16),
    Link(String),
    Content(String),
}

impl NotFetched {
    pub fn told(&self) -> String {
        match self {
            NotFetched::Refused => "the store refused its url and a new one: order it again, and ask for support if this repeats".into(),
            NotFetched::NotAllowed => "this node does not allow its store's address: order it again, and ask for support if this repeats".into(),
            NotFetched::Answered(404) => "the store no longer has it: check get-storage and order it again with what is there".into(),
            NotFetched::Answered(status) => format!("the store answered {status}: order it again, and ask for support if this repeats"),
            NotFetched::Link(_) => "the link to the store failed or stalled: order it again, with smaller inputs if this repeats".into(),
            NotFetched::Content(_) => "it is not what the order recorded, an archive the node refuses, or more than the disk holds: check it with get-storage".into(),
        }
    }
}

impl From<String> for NotFetched {
    fn from(why: String) -> Self {
        NotFetched::Content(why)
    }
}

impl std::fmt::Display for NotFetched {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NotFetched::Refused => f.write_str("the store refused an input's url"),
            NotFetched::NotAllowed => f.write_str(
                "an input's url is not https to a public address, and the node reaches no other: http only to its host with WINDLET_NODE_MEMBER_CLEARTEXT, a private address only when its door is at one",
            ),
            NotFetched::Answered(status) => write!(f, "the store answered an input with {status}"),
            NotFetched::Link(why) | NotFetched::Content(why) => f.write_str(why),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Input {
    pub key: String,
    /// What the order recorded; none for a file in the team's own store, whose size the door does not know.
    pub bytes: Option<u64>,
    pub url: String,
    pub unpack: bool,
    /// Where the input is in the team's own store, which the node reads with its own key; the url is signed from it.
    pub store: Option<crate::platform::DoorStore>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Unpacked {
    pub entries: usize,
    pub bytes: u64,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct Listing {
    pub files: Vec<(String, u64, u64)>,
    pub truncated: bool,
    pub skipped: usize,
}

fn relative(path: &Path) -> Result<Vec<&std::ffi::OsStr>, String> {
    let mut parts = Vec::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => parts.push(part),
            Component::CurDir => {}
            Component::ParentDir => return Err(format!("{} climbs out of its directory", path.display())),
            Component::RootDir | Component::Prefix(_) => return Err(format!("{} is an absolute path", path.display())),
        }
    }
    Ok(parts)
}

fn make_dirs(root: &Path, parts: &[&std::ffi::OsStr]) -> Result<PathBuf, String> {
    let mut at = root.to_path_buf();
    for part in parts {
        at.push(part);
        match std::fs::symlink_metadata(&at) {
            Ok(m) if m.is_dir() => {}
            Ok(_) => return Err(format!("{} is in the way of a directory", at.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir(&at).map_err(|e| format!("{}: {e}", at.display()))?;
                std::fs::set_permissions(&at, std::fs::Permissions::from_mode(DIR_MODE))
                    .map_err(|e| format!("{}: {e}", at.display()))?;
            }
            Err(e) => return Err(format!("{}: {e}", at.display())),
        }
    }
    Ok(at)
}

pub fn write_file(root: &Path, key: &str, source: impl Read, most_bytes: u64) -> Result<u64, String> {
    let parts = relative(Path::new(key))?;
    write_parts(root, &parts, source, most_bytes)
}

fn write_parts(root: &Path, parts: &[&std::ffi::OsStr], mut source: impl Read, most_bytes: u64) -> Result<u64, String> {
    let Some((name, parents)) = parts.split_last() else {
        return Err("a file with no name".into());
    };
    let dir = make_dirs(root, parents)?;
    let path = dir.join(name);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(FILE_MODE)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(&path)
        .map_err(|e| format!("{}: {e}", path.display()))?;
    let mut written = 0u64;
    let mut buffer = vec![0u8; 64 << 10];
    loop {
        let n = source
            .read(&mut buffer)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        if n == 0 {
            break;
        }
        written += n as u64;
        if written > most_bytes {
            return Err(format!("{} passes the disk's bound", path.display()));
        }
        file.write_all(&buffer[..n])
            .map_err(|e| format!("{}: {e}", path.display()))?;
    }
    file.set_permissions(std::fs::Permissions::from_mode(FILE_MODE))
        .map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(written)
}

pub fn unpack(mut source: impl Read, target: &Path, most_bytes: u64) -> Result<Unpacked, String> {
    let mut head = Vec::with_capacity(512);
    (&mut source)
        .take(512)
        .read_to_end(&mut head)
        .map_err(|e| format!("the archive: {e}"))?;
    let gzipped = head.starts_with(&[0x1f, 0x8b]) && head.get(257..262) != Some(&b"ustar"[..]);
    let source = std::io::Cursor::new(head).chain(source);
    let reader: Box<dyn Read> = match gzipped {
        true => Box::new(flate2::read::GzDecoder::new(source)),
        false => Box::new(source),
    };
    let mut archive = tar::Archive::new(reader);
    let entries = archive.entries().map_err(|e| format!("the archive: {e}"))?;
    let mut done = Unpacked::default();
    for entry in entries {
        let entry = entry.map_err(|e| format!("the archive: {e}"))?;
        done.entries += 1;
        if done.entries > MOST_ENTRIES {
            return Err(format!("the archive holds more than {MOST_ENTRIES} entries"));
        }
        let kind = entry.header().entry_type();
        let path = entry.path().map_err(|e| format!("the archive: {e}"))?.into_owned();
        let parts = relative(&path)?;
        match kind {
            tar::EntryType::Directory => {
                make_dirs(target, &parts)?;
            }
            tar::EntryType::Regular | tar::EntryType::Continuous => {
                let left = most_bytes.saturating_sub(done.bytes);
                done.bytes += write_parts(target, &parts, entry, left)?;
            }
            other => {
                return Err(format!(
                    "{} is an entry of kind {:?}: only files and directories are taken",
                    path.display(),
                    other
                ))
            }
        }
    }
    Ok(done)
}

pub fn open_to_the_peer(dir: &Path) -> std::io::Result<()> {
    let open = |path: &Path, more: u32| -> std::io::Result<()> {
        let mode = std::fs::symlink_metadata(path)?.permissions().mode();
        match mode & more == more {
            true => Ok(()),
            false => std::fs::set_permissions(path, std::fs::Permissions::from_mode((mode | more) & 0o7777)),
        }
    };
    open(dir, 0o500)?;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() {
            open_to_the_peer(&entry.path())?;
        } else if kind.is_file() {
            open(&entry.path(), 0o400)?;
        }
    }
    Ok(())
}

pub struct Parts {
    tx: tokio::sync::mpsc::Sender<Vec<u8>>,
    buffer: Vec<u8>,
    part_bytes: usize,
    sent: bool,
}

impl Parts {
    pub fn new(tx: tokio::sync::mpsc::Sender<Vec<u8>>, part_bytes: usize) -> Self {
        Self {
            tx,
            buffer: Vec::with_capacity(part_bytes.min(1 << 20)),
            part_bytes,
            sent: false,
        }
    }

    fn send(&mut self, part: Vec<u8>) -> std::io::Result<()> {
        self.sent = true;
        self.tx
            .blocking_send(part)
            .map_err(|_| std::io::Error::from(std::io::ErrorKind::BrokenPipe))
    }

    pub fn finish(mut self) -> std::io::Result<()> {
        let last = std::mem::take(&mut self.buffer);
        match last.is_empty() && self.sent {
            true => Ok(()),
            false => self.send(last),
        }
    }
}

impl Write for Parts {
    fn write(&mut self, mut bytes: &[u8]) -> std::io::Result<usize> {
        let taken = bytes.len();
        while !bytes.is_empty() {
            let room = self.part_bytes - self.buffer.len();
            let n = room.min(bytes.len());
            self.buffer.extend_from_slice(&bytes[..n]);
            bytes = &bytes[n..];
            if self.buffer.len() == self.part_bytes {
                let full = std::mem::replace(&mut self.buffer, Vec::with_capacity(self.part_bytes.min(1 << 20)));
                self.send(full)?;
            }
        }
        Ok(taken)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

struct Counted<W> {
    inner: W,
    written: u64,
}

impl<W: Write> Write for Counted<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let n = self.inner.write(bytes)?;
        self.written += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

pub fn pack<W: Write>(root: &Path, sink: W) -> std::io::Result<(Listing, W)> {
    let mut builder = tar::Builder::new(Counted {
        inner: sink,
        written: 0,
    });
    let mut listing = Listing::default();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        let mut found: Vec<std::fs::DirEntry> = match std::fs::read_dir(&dir) {
            Ok(read) => read.flatten().collect(),
            Err(e) if dir == root && e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(_) => {
                listing.skipped += 1;
                continue;
            }
        };
        found.sort_by_key(|e| e.file_name());
        for entry in found.into_iter().rev() {
            let Ok(kind) = entry.file_type() else {
                listing.skipped += 1;
                continue;
            };
            if kind.is_dir() {
                dirs.push(entry.path());
                continue;
            }
            if !kind.is_file() {
                continue;
            }
            let Ok(relative) = entry.path().strip_prefix(root).map(Path::to_path_buf) else {
                continue;
            };
            let opened = std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
                .open(entry.path());
            let Ok(file) = opened else {
                listing.skipped += 1;
                continue;
            };
            let Ok(meta) = file.metadata() else {
                listing.skipped += 1;
                continue;
            };
            if !meta.is_file() {
                continue;
            }
            let mut header = tar::Header::new_gnu();
            header.set_size(meta.len());
            header.set_mode(FILE_MODE);
            header.set_mtime(
                meta.modified()
                    .ok()
                    .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                    .map_or(0, |d| d.as_secs()),
            );
            builder.append_data(&mut header, &relative, file.take(meta.len()))?;
            let offset = builder.get_ref().written - meta.len().div_ceil(512) * 512;
            let name = relative.to_string_lossy().to_string();
            match listing.files.len() < MOST_LISTED && name.len() <= LONGEST_LISTED_PATH {
                true => listing.files.push((name, meta.len(), offset)),
                false => listing.truncated = true,
            }
        }
    }
    let mut sink = builder.into_inner()?.inner;
    sink.flush()?;
    Ok((listing, sink))
}

struct Chunks {
    rx: tokio::sync::mpsc::Receiver<Result<bytes::Bytes, String>>,
    held: bytes::Bytes,
}

impl Read for Chunks {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        while self.held.is_empty() {
            match self.rx.blocking_recv() {
                Some(Ok(chunk)) => self.held = chunk,
                Some(Err(why)) => return Err(std::io::Error::other(why)),
                None => return Ok(0),
            }
        }
        let n = into.len().min(self.held.len());
        into[..n].copy_from_slice(&self.held[..n]);
        bytes::Buf::advance(&mut self.held, n);
        Ok(n)
    }
}

/// A store's url names a public address, and the client connects to the address it checked: a name that resolves to
/// no public address is not reached, so a door cannot have the node read or write a service on its loopback or LAN.
pub(crate) struct PublicOnly;

impl reqwest::dns::Resolve for PublicOnly {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        Box::pin(async move {
            let host = name.as_str().to_string();
            let found: Vec<std::net::SocketAddr> = tokio::net::lookup_host((host.as_str(), 0))
                .await?
                .filter(|a| crate::image::public(a.ip()))
                .collect();
            if found.is_empty() {
                return Err(format!("{host} resolves to no public address").into());
            }
            Ok(Box::new(found.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

/// Whether a url's host is a public address when it is written as one; a name is held by [`PublicOnly`]. The host is the
/// one the client itself reads from the url, so no spelling of an address it connects to reads here as a name.
pub(crate) fn literal_public(url: &str) -> bool {
    match host_address(url) {
        Ok(Some(ip)) => crate::image::public(ip),
        Ok(None) => true,
        Err(()) => false,
    }
}

/// The address a url's host is, as the HTTP client parses it: `None` for a name, an error for a url it does not read.
pub(crate) fn host_address(url: &str) -> Result<Option<std::net::IpAddr>, ()> {
    let parsed = reqwest::Url::parse(url).map_err(|_| ())?;
    let host = parsed.host_str().ok_or(())?;
    Ok(host.trim_start_matches('[').trim_end_matches(']').parse().ok())
}

#[derive(Clone)]
pub struct Storage {
    client: reqwest::Client,
    open_client: reqwest::Client,
    cleartext: Cleartext,
    private: bool,
    stall: Duration,
}

impl Storage {
    /// `private` lets the urls a door hands name private addresses, for a door that is at one itself: on this machine
    /// or its LAN, where its store is too.
    pub fn new(cleartext: Cleartext, private: bool, connect: Duration, stall: Duration) -> Result<Self, String> {
        let builder = || {
            reqwest::Client::builder()
                .connect_timeout(connect)
                .redirect(reqwest::redirect::Policy::none())
                .user_agent(concat!("windlet-node-member/", env!("CARGO_PKG_VERSION")))
        };
        let made = |b: reqwest::ClientBuilder| b.build().map_err(|e| format!("the HTTP client could not be made: {e}"));
        let open_client = made(builder())?;
        let client = match private {
            true => open_client.clone(),
            false => made(builder().no_proxy().dns_resolver(std::sync::Arc::new(PublicOnly)))?,
        };
        Ok(Self {
            client,
            open_client,
            cleartext,
            private,
            stall,
        })
    }

    pub async fn fetch(
        &self,
        input: &Input,
        root: &Path,
        room: &mut u64,
        progress: &AtomicU64,
    ) -> Result<u64, NotFetched> {
        if !self.allows(&input.url) {
            return Err(NotFetched::NotAllowed);
        }
        let response = tokio::time::timeout(self.stall, self.client.get(&input.url).send())
            .await
            .map_err(|_| NotFetched::Link("the store did not answer".into()))?
            .map_err(|e| NotFetched::Link(format!("the store could not be reached: {}", e.without_url())))?;
        if response.status() == reqwest::StatusCode::FORBIDDEN {
            return Err(NotFetched::Refused);
        }
        if !response.status().is_success() {
            return Err(NotFetched::Answered(response.status().as_u16()));
        }
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<bytes::Bytes, String>>(4);
        let target = if input.unpack {
            unpack_target(&input.key)?
        } else {
            input.key.clone()
        };
        relative(Path::new(&target))?;
        let (root, bound, unpacking) = (root.to_path_buf(), *room, input.unpack);
        let writing = tokio::task::spawn_blocking(move || {
            let chunks = Chunks {
                rx,
                held: bytes::Bytes::new(),
            };
            match unpacking {
                true => {
                    let dir = make_dirs(&root, &relative(Path::new(&target))?)?;
                    unpack(chunks, &dir, bound).map(|u| u.bytes)
                }
                false => write_file(&root, &target, chunks, bound),
            }
        });
        let mut body = response.bytes_stream();
        let mut read = 0u64;
        let sent: Result<(), NotFetched> = loop {
            match tokio::time::timeout(self.stall, body.next()).await {
                Err(_) => break Err(NotFetched::Link("the store sent nothing for too long".into())),
                Ok(None) => break Ok(()),
                Ok(Some(Err(e))) => {
                    break Err(NotFetched::Link(format!(
                        "the input could not be read: {}",
                        e.without_url()
                    )))
                }
                Ok(Some(Ok(chunk))) => {
                    read += chunk.len() as u64;
                    progress.fetch_add(chunk.len() as u64, Ordering::Relaxed);
                    if let Some(recorded) = input.bytes.filter(|r| read > *r) {
                        break Err(NotFetched::Content(format!(
                            "an input is larger than the {recorded} bytes the order recorded"
                        )));
                    }
                    if tx.send(Ok(chunk)).await.is_err() {
                        break Ok(());
                    }
                }
            }
        };
        if let Err(why) = &sent {
            let _ = tx.send(Err(why.to_string())).await;
        }
        drop(tx);
        let written = writing.await.map_err(|e| e.to_string())?;
        sent?;
        let written = written?;
        if let Some(recorded) = input.bytes.filter(|r| read != *r) {
            return Err(NotFetched::Content(format!(
                "an input is {read} bytes, not the {recorded} bytes the order recorded"
            )));
        }
        *room = room.saturating_sub(written);
        Ok(read)
    }

    /// A POST or DELETE to a store with a signed URL: its status and its body, read up to 64 KiB.
    pub async fn call(
        &self,
        method: reqwest::Method,
        url: &str,
        body: Option<String>,
        answered_within: Option<std::time::Duration>,
    ) -> Result<(u16, String), String> {
        if !self.allows(url) {
            return Err(
                "the store's url is not https to a public address: http only to its host with WINDLET_NODE_MEMBER_CLEARTEXT, a private address only when the door is at one".into(),
            );
        }
        let mut request = self.client.request(method, url);
        if let Some(body) = body {
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/xml")
                .body(body);
        }
        let by = tokio::time::Instant::now() + answered_within.unwrap_or(self.stall).max(self.stall);
        let response = tokio::time::timeout_at(by, request.send())
            .await
            .map_err(|_| "the store did not answer".to_string())?
            .map_err(|e| format!("the store could not be reached: {}", e.without_url()))?;
        let status = response.status().as_u16();
        let text = tokio::time::timeout_at(by, response.text())
            .await
            .map_err(|_| "the store did not finish its answer".to_string())?
            .map_err(|_| "the store did not finish its answer".to_string())?;
        Ok((status, text.chars().take(64 * 1024).collect()))
    }

    pub fn stall(&self) -> Duration {
        self.stall
    }

    /// Whether the urls a door hands may name private addresses, its own being at one.
    pub fn private(&self) -> bool {
        self.private
    }

    /// The same storage for the urls the node builds itself from the owner's own store (`WINDLET_NODE_MEMBER_STORE`),
    /// which the door does not choose: held to the cleartext rule alone, at whatever address the owner named.
    pub fn owners(&self) -> Self {
        Self {
            client: self.open_client.clone(),
            private: true,
            ..self.clone()
        }
    }

    fn allows(&self, url: &str) -> bool {
        self.cleartext.allows(url) && (self.private || literal_public(url))
    }

    pub async fn put(&self, url: &str, part: bytes::Bytes) -> Result<Option<String>, String> {
        if !self.allows(url) {
            return Err(
                "a part's url is not https to a public address: http only to its host with WINDLET_NODE_MEMBER_CLEARTEXT, a private address only when the door is at one".into(),
            );
        }
        let response = self
            .client
            .put(url)
            .body(part)
            .send()
            .await
            .map_err(|e| format!("the store could not be reached: {}", e.without_url()))?;
        if !response.status().is_success() {
            return Err(format!("the store answered a part with {}", response.status().as_u16()));
        }
        Ok(response
            .headers()
            .get(reqwest::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string))
    }

    pub async fn put_file(
        &self,
        url: &str,
        mut file: std::fs::File,
        bytes: u64,
        headers: &[(&str, &str)],
    ) -> Result<String, String> {
        if !self.allows(url) {
            return Err(
                "a file's url is not https to a public address: http only to its host with WINDLET_NODE_MEMBER_CLEARTEXT, a private address only when the door is at one".into(),
            );
        }
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<bytes::Bytes, std::io::Error>>(4);
        let reading = tokio::task::spawn_blocking(move || {
            let mut hash = sha2::Sha256::new();
            let mut chunk = vec![0u8; FILE_CHUNK];
            let mut left = bytes;
            while left > 0 {
                let want = chunk.len().min(usize::try_from(left).unwrap_or(usize::MAX));
                let read = match file.read(&mut chunk[..want]) {
                    Ok(0) => Err(std::io::Error::other("the file is shorter than it was")),
                    other => other,
                };
                match read {
                    Ok(n) => {
                        hash.update(&chunk[..n]);
                        left -= n as u64;
                        if tx
                            .blocking_send(Ok(bytes::Bytes::copy_from_slice(&chunk[..n])))
                            .is_err()
                        {
                            return None;
                        }
                    }
                    Err(e) => {
                        let _ = tx.blocking_send(Err(e));
                        return None;
                    }
                }
            }
            Some(hash.finalize().iter().map(|b| format!("{b:02x}")).collect::<String>())
        });
        let body = reqwest::Body::wrap_stream(futures::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|chunk| (chunk, rx))
        }));
        let bound = self.stall + Duration::from_secs(bytes / FILE_CHUNK as u64);
        let request = headers.iter().fold(self.client.put(url), |request, (name, value)| {
            request.header(*name, *value)
        });
        let response = tokio::time::timeout(
            bound,
            request.header(reqwest::header::CONTENT_LENGTH, bytes).body(body).send(),
        )
        .await
        .map_err(|_| "the store did not take the file in time".to_string())?
        .map_err(|e| format!("the store could not be reached: {}", e.without_url()))?;
        if !response.status().is_success() {
            return Err(format!("the store answered a file with {}", response.status().as_u16()));
        }
        reading
            .await
            .ok()
            .flatten()
            .ok_or_else(|| "the file could not be read to its end".to_string())
    }
}

pub fn unpack_target(key: &str) -> Result<String, String> {
    let dir = match key.strip_suffix('/') {
        Some(dir) => dir,
        None => key.rsplit_once('/').map_or("", |(dir, _)| dir),
    };
    match dir.starts_with("orders/") {
        true => Ok(dir.to_string()),
        false => Err(format!("{key} is not an earlier order's output")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parts_of(bytes: usize, part_bytes: usize) -> Vec<usize> {
        let (tx, mut rx) = tokio::sync::mpsc::channel(64);
        let mut parts = Parts::new(tx, part_bytes);
        parts.write_all(&vec![7u8; bytes]).unwrap();
        parts.finish().unwrap();
        let mut sizes = Vec::new();
        while let Ok(part) = rx.try_recv() {
            sizes.push(part.len());
        }
        sizes
    }

    #[test]
    fn an_archive_that_fills_its_last_part_exactly_sends_no_empty_part_after_it() {
        assert_eq!(parts_of(2048, 1024), vec![1024, 1024]);
        assert_eq!(parts_of(2560, 1024), vec![1024, 1024, 512]);
        assert_eq!(parts_of(512, 1024), vec![512]);
        assert_eq!(parts_of(0, 1024), vec![0]);
    }

    #[tokio::test]
    async fn a_door_off_private_addresses_hands_no_url_the_node_reaches_on_its_loopback_or_lan() {
        let store = Storage::new(Cleartext::Vpn, false, Duration::from_secs(1), Duration::from_secs(1)).unwrap();
        for url in [
            "http://127.0.0.1:8080/k",
            "https://10.0.0.7/k",
            "https://[::1]:9000/k",
            "https://169.254.169.254/latest",
            "https://localhost/k",
            "https://127.0.0.1\\@store.example/k",
            "https://2130706433/k",
            "https://0x7f.1/k",
            "https://0177.0.0.1/k",
            "https://[::ffff:10.0.0.7]/k",
        ] {
            assert!(store.put(url, bytes::Bytes::from_static(b"x")).await.is_err(), "{url}");
        }
        for url in [
            "https://127.0.0.1\\@store.example/k",
            "https://2130706433/k",
            "https://0x7f.1/k",
            "https://[::ffff:10.0.0.7]/k",
        ] {
            assert!(!literal_public(url), "{url} is read as the client reads it, an address");
        }
        assert!(!literal_public("not a url"));
        assert!(store.allows("https://203.0.113.9/k"));
        assert!(store.allows("https://store.example/k"));
        let private = Storage::new(
            Cleartext::Loopback,
            true,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        assert!(
            private.allows("http://127.0.0.1:8080/k"),
            "a door on loopback hands loopback urls"
        );
    }

    #[tokio::test]
    async fn an_input_at_an_address_the_node_does_not_allow_tells_the_renter_no_setting_of_the_node() {
        let store = Storage::new(
            Cleartext::Loopback,
            true,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        let input = Input {
            key: "k".into(),
            bytes: Some(1),
            url: "http://store.example/k".into(),
            unpack: false,
            store: None,
        };
        let root = dir();
        let why = store
            .fetch(&input, &root, &mut 1, &AtomicU64::new(0))
            .await
            .unwrap_err();
        assert_eq!(why, NotFetched::NotAllowed);
        assert!(why.to_string().contains("WINDLET_NODE_MEMBER_CLEARTEXT"), "{why}");
        assert!(!why.told().contains("WINDLET_NODE_MEMBER_CLEARTEXT"), "{}", why.told());
    }

    fn dir() -> PathBuf {
        let d = std::env::temp_dir().join(format!("windlet-node-member-storage-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn gz(build: impl FnOnce(&mut tar::Builder<Vec<u8>>)) -> Vec<u8> {
        let mut builder = tar::Builder::new(Vec::new());
        build(&mut builder);
        let tarred = builder.into_inner().unwrap();
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(&tarred).unwrap();
        encoder.finish().unwrap()
    }

    fn raw(builder: &mut tar::Builder<Vec<u8>>, name: &str, kind: tar::EntryType, link: Option<&str>, data: &[u8]) {
        let mut header = tar::Header::new_gnu();
        header.as_old_mut().name[..name.len()].copy_from_slice(name.as_bytes());
        if let Some(link) = link {
            header.as_old_mut().linkname[..link.len()].copy_from_slice(link.as_bytes());
        }
        header.set_entry_type(kind);
        header.set_size(data.len() as u64);
        header.set_mode(0o777);
        header.set_cksum();
        builder.append(&header, data).unwrap();
    }

    fn file(builder: &mut tar::Builder<Vec<u8>>, name: &str, data: &[u8]) {
        raw(builder, name, tar::EntryType::Regular, None, data);
    }

    fn tree(root: &Path) -> Vec<String> {
        let mut found = Vec::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(d) = stack.pop() {
            for e in std::fs::read_dir(&d).unwrap().flatten() {
                found.push(e.path().strip_prefix(root).unwrap().to_string_lossy().to_string());
                if e.file_type().unwrap().is_dir() {
                    stack.push(e.path());
                }
            }
        }
        found.sort();
        found
    }

    #[test]
    fn an_archive_of_files_and_directories_is_unpacked_with_modes_of_644_and_755() {
        let root = dir();
        let target = root.join("orders/o1");
        std::fs::create_dir_all(&target).unwrap();
        let archive = gz(|b| {
            raw(b, "ckpt/", tar::EntryType::Directory, None, b"");
            file(b, "ckpt/model.bin", b"weights");
            file(b, "./log.txt", b"hello");
        });
        let done = unpack(&archive[..], &target, 1 << 20).unwrap();
        assert_eq!(done, Unpacked { entries: 3, bytes: 12 });
        assert_eq!(std::fs::read(target.join("ckpt/model.bin")).unwrap(), b"weights");
        let mode = |p: &str| std::fs::metadata(target.join(p)).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode("ckpt"), 0o755);
        assert_eq!(mode("ckpt/model.bin"), 0o644);
        assert_eq!(mode("log.txt"), 0o644);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn an_entry_that_climbs_out_is_absolute_a_link_a_device_or_a_fifo_is_refused_and_nothing_lands_outside() {
        let hostile: Vec<(&str, Vec<u8>)> = vec![
            ("a parent", gz(|b| file(b, "../escape", b"x"))),
            ("a parent in the middle", gz(|b| file(b, "a/../../escape", b"x"))),
            (
                "an absolute path",
                gz(|b| file(b, "/tmp/windlet-node-member-escape", b"x")),
            ),
            (
                "a symlink",
                gz(|b| raw(b, "link", tar::EntryType::Symlink, Some("/etc"), b"")),
            ),
            (
                "a hard link",
                gz(|b| {
                    file(b, "real", b"x");
                    raw(b, "hard", tar::EntryType::Link, Some("real"), b"")
                }),
            ),
            ("a device", gz(|b| raw(b, "dev", tar::EntryType::Char, None, b""))),
            (
                "a block device",
                gz(|b| raw(b, "dev", tar::EntryType::Block, None, b"")),
            ),
            ("a fifo", gz(|b| raw(b, "fifo", tar::EntryType::Fifo, None, b""))),
            ("a not-gzip stream", b"not an archive".to_vec()),
        ];
        for (what, archive) in hostile {
            let root = dir();
            let target = root.join("inside");
            std::fs::create_dir_all(&target).unwrap();
            assert!(unpack(&archive[..], &target, 1 << 20).is_err(), "{what} is refused");
            assert!(!root.join("escape").exists(), "{what} wrote outside");
            assert!(!target.join("link").exists() && !target.join("hard").exists());
            let _ = std::fs::remove_dir_all(root);
        }
    }

    #[test]
    fn an_entry_written_through_a_directory_that_is_a_link_is_refused() {
        let root = dir();
        let target = root.join("inside");
        let outside = root.join("outside");
        std::fs::create_dir_all(&target).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::os::unix::fs::symlink(&outside, target.join("d")).unwrap();
        let archive = gz(|b| file(b, "d/x", b"x"));
        assert!(unpack(&archive[..], &target, 1 << 20).is_err());
        assert!(tree(&outside).is_empty());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn an_archive_is_bounded_by_the_disk_and_by_100000_entries() {
        let root = dir();
        let big = gz(|b| file(b, "big", &vec![1u8; 4096]));
        assert!(unpack(&big[..], &root, 4095).is_err(), "past the disk");
        assert!(unpack(&big[..], &dir(), 4096).is_ok());
        let many = gz(|b| {
            for i in 0..=MOST_ENTRIES {
                raw(b, &format!("d{i}/"), tar::EntryType::Directory, None, b"");
            }
        });
        let target = dir();
        assert!(unpack(&many[..], &target, 1 << 20).is_err(), "past 100,000 entries");
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn a_name_that_is_not_text_is_packed_and_unpacked_by_its_bytes() {
        use std::os::unix::ffi::OsStrExt;
        let root = dir();
        let out = root.join("out");
        std::fs::create_dir_all(out.join(std::ffi::OsStr::from_bytes(b"d\xff"))).unwrap();
        std::fs::write(out.join(std::ffi::OsStr::from_bytes(b"d\xff/caf\xe9.bin")), b"x").unwrap();
        let mut packed = Vec::new();
        pack(&out, &mut packed).unwrap();
        let back = dir();
        let done = unpack(&packed[..], &back, 1 << 20).unwrap();
        assert_eq!(done.bytes, 1);
        assert_eq!(
            std::fs::read(back.join(std::ffi::OsStr::from_bytes(b"d\xff/caf\xe9.bin"))).unwrap(),
            b"x"
        );
        let climbing = gz(|b| raw(b, "d\u{ff}/../../x", tar::EntryType::Regular, None, b"x"));
        assert!(unpack(&climbing[..], &dir(), 1 << 20).is_err());
        let _ = std::fs::remove_dir_all(root);
    }

    struct Trickle<'a>(&'a [u8]);

    impl Read for Trickle<'_> {
        fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
            let n = self.0.len().min(into.len()).min(1);
            into[..n].copy_from_slice(&self.0[..n]);
            self.0 = &self.0[n..];
            Ok(n)
        }
    }

    #[test]
    fn a_gzipped_or_plain_archive_is_told_apart_by_its_first_bytes_however_they_arrive() {
        let gzipped = gz(|b| file(b, "a.txt", b"aaa"));
        let root = dir();
        assert_eq!(unpack(Trickle(&gzipped), &root, 1 << 20).unwrap().bytes, 3);
        let mut builder = tar::Builder::new(Vec::new());
        let mut header = tar::Header::new_gnu();
        header.as_old_mut().name[..3].copy_from_slice(&[0x1f, 0x8b, b'x']);
        header.set_entry_type(tar::EntryType::Regular);
        header.set_size(2);
        header.set_mode(0o644);
        header.set_cksum();
        builder.append(&header, &b"bb"[..]).unwrap();
        let plain = builder.into_inner().unwrap();
        assert!(plain.starts_with(&[0x1f, 0x8b]));
        let other = dir();
        assert_eq!(unpack(Trickle(&plain), &other, 1 << 20).unwrap().bytes, 2);
        let _ = std::fs::remove_dir_all(root);
        let _ = std::fs::remove_dir_all(other);
    }

    #[test]
    fn a_file_that_is_already_there_is_never_overwritten() {
        let root = dir();
        std::fs::write(root.join("x"), b"mine").unwrap();
        let archive = gz(|b| file(b, "x", b"theirs"));
        assert!(unpack(&archive[..], &root, 1 << 20).is_err());
        assert_eq!(std::fs::read(root.join("x")).unwrap(), b"mine");
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn a_plain_input_lands_at_its_key_under_directories_of_755_and_a_key_that_climbs_is_refused() {
        let root = dir();
        let wrote = write_file(&root, "data/train/a.csv", &b"1,2\n"[..], 100).unwrap();
        assert_eq!(wrote, 4);
        let mode = |p: &str| std::fs::metadata(root.join(p)).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode("data"), 0o755);
        assert_eq!(mode("data/train/a.csv"), 0o644);
        assert!(write_file(&root, "../x", &b"x"[..], 100).is_err());
        assert!(write_file(&root, "/x", &b"x"[..], 100).is_err());
        assert!(write_file(&root, "data/train/a.csv", &b"x"[..], 100).is_err());
        assert!(write_file(&root, "big", &b"12345"[..], 4).is_err());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn an_earlier_orders_archive_unpacks_into_its_own_directory_under_orders() {
        assert_eq!(unpack_target("orders/o1/output.tar.gz").unwrap(), "orders/o1");
        assert_eq!(unpack_target("orders/o1/").unwrap(), "orders/o1");
        assert!(unpack_target("data/x.tar.gz").is_err());
        assert!(unpack_target("output.tar.gz").is_err());
    }

    #[test]
    fn what_is_packed_is_the_regular_files_alone_listed_with_their_sizes_and_an_empty_directory_is_an_empty_archive() {
        let root = dir();
        let out = root.join("output");
        std::fs::create_dir_all(out.join("sub")).unwrap();
        std::fs::write(out.join("a.txt"), b"aaa").unwrap();
        std::fs::write(out.join("sub/b.txt"), b"bb").unwrap();
        std::os::unix::fs::symlink("/etc/passwd", out.join("link")).unwrap();
        std::os::unix::fs::symlink(&root, out.join("sub/dirlink")).unwrap();
        let mut packed = Vec::new();
        let (listing, _) = pack(&out, &mut packed).unwrap();
        assert_eq!(
            listing.files,
            vec![("a.txt".to_string(), 3, 512), ("sub/b.txt".to_string(), 2, 1536)]
        );
        assert!(!listing.truncated);
        assert!(!packed.starts_with(&[0x1f, 0x8b]));
        let slice = |o: u64, n: u64| packed[o as usize..(o + n) as usize].to_vec();
        assert_eq!((slice(512, 3), slice(1536, 2)), (b"aaa".to_vec(), b"bb".to_vec()));
        let back = dir();
        let done = unpack(&packed[..], &back, 1 << 20).unwrap();
        assert_eq!(done.bytes, 5);
        assert_eq!(tree(&back), vec!["a.txt", "sub", "sub/b.txt"]);

        let empty = dir();
        let mut packed = Vec::new();
        let (listing, _) = pack(&empty, &mut packed).unwrap();
        assert!(listing.files.is_empty());
        assert_eq!(unpack(&packed[..], &dir(), 0).unwrap(), Unpacked::default());
        let mut missing = Vec::new();
        assert!(pack(&root.join("nothing"), &mut missing).unwrap().0.files.is_empty());
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn a_listing_holds_a_thousand_files_and_says_when_there_were_more() {
        let root = dir();
        for i in 0..=MOST_LISTED {
            std::fs::write(root.join(format!("f{i:04}")), b"x").unwrap();
        }
        let (listing, _) = pack(&root, std::io::sink()).unwrap();
        assert_eq!(listing.files.len(), MOST_LISTED);
        assert!(listing.truncated);
        let _ = std::fs::remove_dir_all(root);
    }
}
