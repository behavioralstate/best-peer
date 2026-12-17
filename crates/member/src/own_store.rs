use std::fmt;

use base64::Engine as _;
use sha2::{Digest, Sha256};

use crate::settings::{Cleartext, Key};

pub const STORE: &str = "WINDLET_NODE_MEMBER_STORE";
pub const STORE_KEY_ID: &str = "WINDLET_NODE_MEMBER_STORE_KEY_ID";
pub const STORE_SECRET: &str = "WINDLET_NODE_MEMBER_STORE_KEY";
pub const DEFAULT_REGION: &str = "us-east-1";
/// S3 refuses to complete an upload whose parts but the last are smaller.
pub const SMALLEST_PART: u64 = 5 << 20;
pub const SIGNED_FOR_SECONDS: u64 = 3600;
pub const NOT_THIS_STORE: &str = "the node holds no key for the store its door named for the output";
pub const LAND_NOT_THIS_STORE: &str = "not stored: the node holds no key for the store its door named for it";
pub const INPUT_NOT_THIS_STORE: &str = "the node holds no key for the store its door named for it";
pub const INPUT_READ_REFUSED: &str =
    "the team's own store refused the node's signed read: check that the node's store key may read under the store's prefix, and the machine's clock";
/// The Azure Blob service version the member's shared access signatures are written for.
pub const AZURE_VERSION: &str = "2026-04-06";

const ALGORITHM: &str = "AWS4-HMAC-SHA256";
const UNSIGNED: &str = "UNSIGNED-PAYLOAD";
const SHAPE: &str = "s3:https://<endpoint>/<bucket>[/<prefix>]?region=<region> or azure-blob:https://<account>.blob.core.windows.net/<container>[/<prefix>]";

/// Which kind of object store a team's store is. Each writes an output the same way, in parts that are then committed as one
/// object, under its own names: an S3 multipart upload (parts, a completion, an abort) or an Azure block blob (blocks, a block
/// list; blocks never committed are discarded by Azure).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    S3,
    AzureBlob,
}

impl Kind {
    pub fn name(self) -> &'static str {
        match self {
            Kind::S3 => "s3",
            Kind::AzureBlob => "azure-blob",
        }
    }
}

/// A store the member holds the key to, named on the machine with its key and never anywhere else: an S3-compatible bucket
/// or an Azure Blob container. The member signs its own requests to it, and writes to it only when its door names this same
/// store.
#[derive(Clone)]
pub struct OwnStore {
    at: Where,
    key_id: String,
    secret: Key,
}

impl fmt::Debug for OwnStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OwnStore")
            .field("url", &self.url())
            .field("key", &"not shown")
            .finish()
    }
}

/// Where a store is, written one way: its kind, then https://<host>[:<port>]/<bucket>[/<prefix>] with ?region=<region> for
/// S3. An Azure container's account is its host's first label, or the path's first part on a host that is an address or
/// localhost, as Azurite serves it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Where {
    pub kind: Kind,
    pub endpoint: String,
    pub host: String,
    pub account: String,
    pub account_in_path: bool,
    pub bucket: String,
    pub prefix: String,
    pub region: String,
}

impl Where {
    pub fn url(&self) -> String {
        let prefix = if self.prefix.is_empty() {
            String::new()
        } else {
            format!("/{}", self.prefix)
        };
        match self.kind {
            Kind::S3 => format!("s3:{}/{}{}?region={}", self.endpoint, self.bucket, prefix, self.region),
            Kind::AzureBlob => format!("azure-blob:{}{}/{}{}", self.endpoint, self.base(), self.bucket, prefix),
        }
    }

    fn base(&self) -> String {
        if self.account_in_path {
            format!("/{}", self.account)
        } else {
            String::new()
        }
    }
}

/// Reads a store's URL, or says why it is not one, naming `name`.
pub fn locate(text: &str, name: &str, cleartext: Cleartext) -> Result<Where, String> {
    let shape = format!("{name}={text:?} is not a store: write {SHAPE}");
    let text = text.trim();
    let (kind, url) = match text.split_once(':') {
        Some(("s3", url)) => (Kind::S3, url),
        Some(("azure-blob", url)) => (Kind::AzureBlob, url),
        _ => return Err(format!("{shape}, its kind first")),
    };
    let (scheme, rest) = url.split_once("://").ok_or_else(|| shape.clone())?;
    let scheme = scheme.to_ascii_lowercase();
    if scheme != "https" && !(scheme == "http" && cleartext.allows(url)) {
        return Err(format!("{shape}, over https"));
    }
    if rest.contains('#') {
        return Err(format!("{shape}, with no fragment"));
    }
    let (rest, query) = match rest.split_once('?') {
        Some((rest, query)) => (rest, Some(query)),
        None => (rest, None),
    };
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    if authority.is_empty() || authority.contains('@') {
        return Err(format!("{shape}, with a host and no user or password"));
    }
    let authority = authority.to_ascii_lowercase();
    let host = match authority.strip_suffix(":443").filter(|_| scheme == "https") {
        Some(bare) => bare.to_string(),
        None => match authority.strip_suffix(":80").filter(|_| scheme == "http") {
            Some(bare) => bare.to_string(),
            None => authority,
        },
    };
    let mut parts = path.split('/').filter(|p| !p.is_empty()).peekable();
    let (account, account_in_path) = match kind {
        Kind::S3 => (String::new(), false),
        Kind::AzureBlob => {
            let bare = host.split(':').next().unwrap_or("");
            let addressed = bare == "localhost" || bare.parse::<std::net::Ipv4Addr>().is_ok() || bare.starts_with('[');
            let account = if addressed {
                parts.next().unwrap_or("").to_string()
            } else {
                bare.split('.').next().unwrap_or("").to_string()
            };
            if !account_name(&account) {
                return Err(format!(
                    "{shape}: the storage account's name is 3 to 24 of a-z 0-9, its host's first label"
                ));
            }
            (account, addressed)
        }
    };
    let bucket = parts.next().unwrap_or("").to_string();
    let named = match kind {
        Kind::S3 => bucket_name(&bucket),
        Kind::AzureBlob => container_name(&bucket),
    };
    if !named {
        return Err(match kind {
            Kind::S3 => format!(
                "{shape}: its path's first part is the bucket, 3 to 63 of a-z 0-9 . - starting and ending with a letter or digit"
            ),
            Kind::AzureBlob => format!(
                "{shape}: its path's first part is the container, 3 to 63 of a-z 0-9 - starting and ending with a letter or digit, no -- in it"
            ),
        });
    }
    let prefix: Vec<&str> = parts.collect();
    if prefix.iter().any(|p| !prefix_part(p)) {
        return Err(format!(
            "{shape}: each part of the prefix is 1 to 63 of A-Z a-z 0-9 . _ -, never . or .."
        ));
    }
    let mut region = String::new();
    if kind == Kind::S3 {
        region = DEFAULT_REGION.to_string();
        for pair in query.unwrap_or("").split('&').filter(|p| !p.is_empty()) {
            match pair.split_once('=') {
                Some(("region", given)) if region_name(given) => region = given.to_string(),
                _ => {
                    return Err(format!(
                        "{shape}: the one query an s3 store takes is region, 1 to 32 of a-z 0-9 -"
                    ))
                }
            }
        }
    } else if query.is_some_and(|q| !q.is_empty()) {
        return Err(format!("{shape}: an azure-blob store takes no query"));
    }
    Ok(Where {
        kind,
        endpoint: format!("{scheme}://{host}"),
        host,
        account,
        account_in_path,
        bucket,
        prefix: prefix.join("/"),
        region,
    })
}

fn bucket_name(b: &str) -> bool {
    (3..=63).contains(&b.len())
        && b.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'.' || c == b'-')
        && b.bytes().next().is_some_and(|c| c.is_ascii_alphanumeric())
        && b.bytes().last().is_some_and(|c| c.is_ascii_alphanumeric())
}

fn container_name(c: &str) -> bool {
    bucket_name(c) && !c.contains('.') && !c.contains("--")
}

fn account_name(a: &str) -> bool {
    (3..=24).contains(&a.len()) && a.bytes().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
}

fn prefix_part(p: &str) -> bool {
    (1..=63).contains(&p.len())
        && p != "."
        && p != ".."
        && p.bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'.' || c == b'_' || c == b'-')
}

fn region_name(r: &str) -> bool {
    (1..=32).contains(&r.len())
        && r.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
}

/// What committing an upload sends: its method, its URL and its body.
pub struct Commit {
    pub method: &'static str,
    pub url: String,
    pub body: String,
}

/// What writing one object whole in one request sends: its URL, and the headers the store needs with it.
pub struct Single {
    pub url: String,
    pub headers: &'static [(&'static str, &'static str)],
}

impl OwnStore {
    /// The store the machine names with its key: all three settings, or none of them. An S3 store's key id is its access key
    /// id and its key the secret; an Azure container's key id is its storage account's name and its key the account key.
    pub fn from_settings(
        url: Option<&str>,
        key_id: Option<&str>,
        secret: Option<&str>,
        cleartext: Cleartext,
    ) -> Result<Option<Self>, String> {
        let named = |v: Option<&str>| v.map(str::trim).filter(|v| !v.is_empty()).map(str::to_string);
        match (named(url), named(key_id), named(secret)) {
            (None, None, None) => Ok(None),
            (Some(url), Some(key_id), Some(secret)) => {
                let at = locate(&url, STORE, cleartext)?;
                if key_id.chars().any(|c| c.is_whitespace() || c.is_control()) || key_id.len() > 128 {
                    return Err(format!("{STORE_KEY_ID} is not a key id"));
                }
                if at.kind == Kind::AzureBlob {
                    if key_id != at.account {
                        return Err(format!(
                            "{STORE_KEY_ID} of an azure-blob store is its storage account's name, {}",
                            at.account
                        ));
                    }
                    if base64::engine::general_purpose::STANDARD.decode(&secret).is_err() {
                        return Err(format!(
                            "{STORE_SECRET} of an azure-blob store is its account key, in base64"
                        ));
                    }
                }
                Ok(Some(OwnStore {
                    at,
                    key_id,
                    secret: Key::new(secret),
                }))
            }
            _ => Err(format!(
                "{STORE}, {STORE_KEY_ID} and {STORE_SECRET} name the node's own store together: set all three, or none"
            )),
        }
    }

    pub fn kind(&self) -> Kind {
        self.at.kind
    }

    pub fn url(&self) -> String {
        self.at.url()
    }

    /// Whether the door's store is this one: the same store, however it was written.
    pub fn is(&self, door: &str, cleartext: Cleartext) -> bool {
        locate(door, "store", cleartext).is_ok_and(|at| at.url() == self.url())
    }

    /// Whether `key` is under the store's prefix, so a door can never have the node write elsewhere in its bucket or container.
    pub fn holds(&self, key: &str) -> bool {
        let under = self.at.prefix.is_empty() || key.starts_with(&format!("{}/", self.at.prefix));
        under
            && !key.is_empty()
            && key.len() <= 1024
            && key.split('/').all(|p| !p.is_empty() && p != "." && p != "..")
            && key.bytes().all(|c| c.is_ascii_graphic())
    }

    /// The least size of every part but the last that the store takes.
    pub fn smallest_part(&self) -> u64 {
        match self.at.kind {
            Kind::S3 => SMALLEST_PART,
            Kind::AzureBlob => 1,
        }
    }

    /// The URL to POST to open an upload of `key`, whose answer [`OwnStore::opened`] reads; none where the store needs no
    /// opening (Azure: a blob's blocks are sent straight away), and the upload is then named by nothing.
    pub fn open(&self, key: &str, now: time::OffsetDateTime) -> Option<String> {
        match self.at.kind {
            Kind::S3 => Some(self.s3_url("POST", key, &[("uploads", "")], now)),
            Kind::AzureBlob => None,
        }
    }

    /// The upload an opening answered.
    pub fn opened(&self, body: &str) -> Option<String> {
        upload_id(body)
    }

    /// The URL to PUT part `number` (from 1) of `key`'s upload to.
    pub fn part(&self, key: &str, upload: &str, number: u32, now: time::OffsetDateTime) -> String {
        match self.at.kind {
            Kind::S3 => self.s3_url(
                "PUT",
                key,
                &[("partNumber", &number.to_string()), ("uploadId", upload)],
                now,
            ),
            Kind::AzureBlob => self.azure_url(key, &[("comp", "block"), ("blockid", &block_id(number))], "cw", now),
        }
    }

    /// What names a stored part in the commit: its ETag on S3, its block id on Azure; none when S3 gave no ETag.
    pub fn part_tag(&self, number: u32, etag: Option<&str>) -> Option<String> {
        match self.at.kind {
            Kind::S3 => etag.map(str::to_string),
            Kind::AzureBlob => Some(block_id(number)),
        }
    }

    /// The request that commits the parts, each with its tag, as the one object `key`.
    pub fn commit(&self, key: &str, upload: &str, parts: &[(u32, String)], now: time::OffsetDateTime) -> Commit {
        match self.at.kind {
            Kind::S3 => Commit {
                method: "POST",
                url: self.s3_url("POST", key, &[("uploadId", upload)], now),
                body: completion(parts),
            },
            Kind::AzureBlob => Commit {
                method: "PUT",
                url: self.azure_url(key, &[("comp", "blocklist")], "cw", now),
                body: block_list(parts),
            },
        }
    }

    /// Whether the store's answer to the commit says the object is there.
    pub fn committed(&self, status: u16, body: &str) -> bool {
        match self.at.kind {
            Kind::S3 => status == 200 && !body.contains("<Error>"),
            Kind::AzureBlob => status == 201,
        }
    }

    /// The request that writes `key` whole in one go: a presigned PUT on S3 (5 GiB at most), a Put Blob on Azure (5000 MiB at
    /// most), which must name the blob's type.
    pub fn single(&self, key: &str, now: time::OffsetDateTime) -> Single {
        match self.at.kind {
            Kind::S3 => Single {
                url: self.s3_url("PUT", key, &[], now),
                headers: &[],
            },
            Kind::AzureBlob => Single {
                url: self.azure_url(key, &[], "cw", now),
                headers: &[("x-ms-blob-type", "BlockBlob")],
            },
        }
    }

    /// The URL to GET one object of the store with, an input of an order: signed to read it alone.
    pub fn read(&self, key: &str, now: time::OffsetDateTime) -> String {
        match self.at.kind {
            Kind::S3 => self.s3_url("GET", key, &[], now),
            Kind::AzureBlob => self.azure_url(key, &[], "r", now),
        }
    }

    /// The URL to DELETE to abort an upload it could not finish; none where the store discards what was never committed
    /// itself (Azure, after a week).
    pub fn abort(&self, key: &str, upload: &str, now: time::OffsetDateTime) -> Option<String> {
        match self.at.kind {
            Kind::S3 => Some(self.s3_url("DELETE", key, &[("uploadId", upload)], now)),
            Kind::AzureBlob => None,
        }
    }

    fn s3_url(&self, method: &str, key: &str, query: &[(&str, &str)], now: time::OffsetDateTime) -> String {
        let path = format!("/{}/{}", self.at.bucket, encode(key, false));
        let signed = presign(
            method,
            &self.at.host,
            &path,
            query,
            &Credential {
                key_id: &self.key_id,
                secret: self.secret.expose(),
                region: &self.at.region,
            },
            now,
            SIGNED_FOR_SECONDS,
        );
        format!("{}{path}?{signed}", self.at.endpoint)
    }

    fn azure_url(&self, key: &str, query: &[(&str, &str)], permissions: &str, now: time::OffsetDateTime) -> String {
        let path = format!("{}/{}/{}", self.at.base(), self.at.bucket, encode(key, false));
        let resource = format!("/blob/{}/{}/{}", self.at.account, self.at.bucket, key);
        let expiry = now.to_offset(time::UtcOffset::UTC) + time::Duration::seconds(SIGNED_FOR_SECONDS as i64);
        let https = self.at.endpoint.starts_with("https://");
        let sas = azure_sas(&resource, permissions, &stamp(expiry), https, self.secret.expose());
        let mut pairs: Vec<String> = query
            .iter()
            .map(|(k, v)| format!("{}={}", encode(k, true), encode(v, true)))
            .collect();
        pairs.push(sas);
        format!("{}{path}?{}", self.at.endpoint, pairs.join("&"))
    }
}

fn stamp(at: time::OffsetDateTime) -> String {
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        at.year(),
        u8::from(at.month()),
        at.day(),
        at.hour(),
        at.minute(),
        at.second()
    )
}

/// The query of an Azure service shared access signature that lets its holder do `permissions` (cw: create and write;
/// r: read) to the one blob `resource` (/blob/<account>/<container>/<blob>) until `expiry`, signed with the account key.
pub fn azure_sas(resource: &str, permissions: &str, expiry: &str, https: bool, account_key: &str) -> String {
    let protocol = if https { "https" } else { "" };
    let to_sign = [
        permissions,
        "",
        expiry,
        resource,
        "",
        "",
        protocol,
        AZURE_VERSION,
        "b",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
    ]
    .join("\n");
    let key = base64::engine::general_purpose::STANDARD
        .decode(account_key)
        .unwrap_or_default();
    let signature = base64::engine::general_purpose::STANDARD.encode(hmac(&key, to_sign.as_bytes()));
    let protocol = if https { "&spr=https" } else { "" };
    format!(
        "se={}&sp={permissions}{protocol}&sv={AZURE_VERSION}&sr=b&sig={}",
        encode(expiry, true),
        encode(&signature, true)
    )
}

/// The block id of part `number`: every block of a blob has an id of the same length.
pub fn block_id(number: u32) -> String {
    base64::engine::general_purpose::STANDARD.encode(format!("{number:06}"))
}

/// The body of an Azure Put Block List committing these blocks in order.
pub fn block_list(parts: &[(u32, String)]) -> String {
    let mut body = String::from("<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList>");
    for (_, id) in parts {
        body.push_str(&format!("<Latest>{id}</Latest>"));
    }
    body.push_str("</BlockList>");
    body
}

pub struct Credential<'a> {
    pub key_id: &'a str,
    pub secret: &'a str,
    pub region: &'a str,
}

/// The query of a SigV4 presigned request, its signature last.
pub fn presign(
    method: &str,
    host: &str,
    path: &str,
    query: &[(&str, &str)],
    credential: &Credential,
    now: time::OffsetDateTime,
    expires: u64,
) -> String {
    let now = now.to_offset(time::UtcOffset::UTC);
    let date = format!("{:04}{:02}{:02}", now.year(), u8::from(now.month()), now.day());
    let stamp = format!("{date}T{:02}{:02}{:02}Z", now.hour(), now.minute(), now.second());
    let scope = format!("{date}/{}/s3/aws4_request", credential.region);
    let mut pairs: Vec<(String, String)> = query.iter().map(|(k, v)| (encode(k, true), encode(v, true))).collect();
    pairs.push(("X-Amz-Algorithm".into(), ALGORITHM.into()));
    pairs.push((
        "X-Amz-Credential".into(),
        encode(&format!("{}/{scope}", credential.key_id), true),
    ));
    pairs.push(("X-Amz-Date".into(), stamp.clone()));
    pairs.push(("X-Amz-Expires".into(), expires.to_string()));
    pairs.push(("X-Amz-SignedHeaders".into(), "host".into()));
    pairs.sort();
    let canonical_query = pairs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let canonical = format!("{method}\n{path}\n{canonical_query}\nhost:{host}\n\nhost\n{UNSIGNED}");
    let to_sign = format!(
        "{ALGORITHM}\n{stamp}\n{scope}\n{}",
        hex(&Sha256::digest(canonical.as_bytes()))
    );
    let mut key = hmac(format!("AWS4{}", credential.secret).as_bytes(), date.as_bytes());
    for part in [credential.region, "s3", "aws4_request"] {
        key = hmac(&key, part.as_bytes());
    }
    format!(
        "{canonical_query}&X-Amz-Signature={}",
        hex(&hmac(&key, to_sign.as_bytes()))
    )
}

fn encode(text: &str, slash: bool) -> String {
    let mut out = String::with_capacity(text.len());
    for b in text.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => out.push(b as char),
            b'/' if !slash => out.push('/'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn hmac(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner = Sha256::new();
    inner.update(block.map(|b| b ^ 0x36));
    inner.update(message);
    let mut outer = Sha256::new();
    outer.update(block.map(|b| b ^ 0x5c));
    outer.update(inner.finalize());
    outer.finalize().into()
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The upload id an S3 CreateMultipartUpload answered, or none.
pub fn upload_id(body: &str) -> Option<String> {
    let start = body.find("<UploadId>")? + "<UploadId>".len();
    let end = body[start..].find("</UploadId>")? + start;
    Some(body[start..end].trim().to_string()).filter(|id| !id.is_empty())
}

/// The body of an S3 CompleteMultipartUpload for these parts and their ETags.
pub fn completion(parts: &[(u32, String)]) -> String {
    let mut body = String::from("<CompleteMultipartUpload>");
    for (number, etag) in parts {
        let etag = etag.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;");
        body.push_str(&format!(
            "<Part><PartNumber>{number}</PartNumber><ETag>{etag}</ETag></Part>"
        ));
    }
    body.push_str("</CompleteMultipartUpload>");
    body
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(unix: i64) -> time::OffsetDateTime {
        time::OffsetDateTime::from_unix_timestamp(unix).unwrap()
    }

    #[test]
    fn a_presigned_get_matches_the_s3_documentations_worked_example() {
        let query = presign(
            "GET",
            "examplebucket.s3.amazonaws.com",
            "/test.txt",
            &[],
            &Credential {
                key_id: "AKIAIOSFODNN7EXAMPLE",
                secret: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
                region: "us-east-1",
            },
            at(1_369_353_600),
            86400,
        );
        assert!(
            query.ends_with("X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"),
            "{query}"
        );
        assert!(query.contains("X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request"));
    }

    #[test]
    fn hmac_matches_rfc_4231_case_2() {
        assert_eq!(
            hex(&hmac(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn a_store_is_read_one_way_and_matched_however_it_was_written() {
        let store = OwnStore::from_settings(
            Some(" s3:https://S3.Example.com:443/team/runs/a?region=eu-west-1 "),
            Some("AKID"),
            Some("secret"),
            Cleartext::Loopback,
        )
        .unwrap()
        .unwrap();
        assert_eq!(store.url(), "s3:https://s3.example.com/team/runs/a?region=eu-west-1");
        assert!(store.is(
            "s3:https://s3.example.com/team/runs/a?region=eu-west-1",
            Cleartext::Loopback
        ));
        assert!(!store.is(
            "s3:https://s3.example.com/team/runs?region=eu-west-1",
            Cleartext::Loopback
        ));
        assert!(!store.is(
            "s3:https://s3.example.com/other/runs/a?region=eu-west-1",
            Cleartext::Loopback
        ));
        assert!(
            !store.is(
                "https://s3.example.com/team/runs/a?region=eu-west-1",
                Cleartext::Loopback
            ),
            "a store names its kind"
        );
        assert!(store.holds("runs/a/orders/o-1/output.tar"));
        assert!(!store.holds("runs/b/orders/o-1/output.tar"), "outside its prefix");
        assert!(!store.holds("runs/a/../b/x"), "no climbing out");
        let plain = OwnStore::from_settings(
            Some("s3:https://store.example.org/bucket-1"),
            Some("k"),
            Some("s"),
            Cleartext::Loopback,
        )
        .unwrap()
        .unwrap();
        assert_eq!(plain.url(), "s3:https://store.example.org/bucket-1?region=us-east-1");
        assert!(format!("{plain:?}").contains("not shown") && !format!("{plain:?}").contains("\"s\""));
    }

    #[test]
    fn a_store_named_in_part_or_badly_is_refused_naming_its_setting() {
        assert!(OwnStore::from_settings(None, None, None, Cleartext::Loopback)
            .unwrap()
            .is_none());
        for (url, id, secret) in [
            (Some("s3:https://s3.example.com/team"), None, Some("s")),
            (Some("s3:https://s3.example.com/team"), Some("k"), None),
            (None, Some("k"), Some("s")),
        ] {
            let why = OwnStore::from_settings(url, id, secret, Cleartext::Loopback).unwrap_err();
            assert!(why.contains("set all three"), "{why}");
        }
        for bad in [
            "https://s3.example.com/team",
            "gcs:https://s3.example.com/team",
            "s3:http://s3.example.com/team",
            "s3:https://user:pw@s3.example.com/team",
            "s3:https://s3.example.com/",
            "s3:https://s3.example.com/Team",
            "s3:https://s3.example.com/team/../x",
            "s3:https://s3.example.com/team?region=EU",
            "s3:https://s3.example.com/team?other=1",
            "s3:https://s3.example.com/team#x",
            "s3:s3.example.com/team",
            "azure-blob:https://teamacct.blob.core.windows.net/",
            "azure-blob:https://teamacct.blob.core.windows.net/my.runs",
            "azure-blob:https://teamacct.blob.core.windows.net/my--runs",
            "azure-blob:https://team-acct.blob.core.windows.net/runs",
            "azure-blob:https://teamacct.blob.core.windows.net/runs?region=x",
        ] {
            let why = OwnStore::from_settings(Some(bad), Some("k"), Some("s"), Cleartext::Loopback).unwrap_err();
            assert!(why.starts_with(STORE), "{bad}: {why}");
        }
        assert!(
            OwnStore::from_settings(
                Some("s3:http://127.0.0.1:9000/team"),
                Some("k"),
                Some("s"),
                Cleartext::Loopback
            )
            .is_ok(),
            "http to a loopback store, as WINDLET_NODE_MEMBER_CLEARTEXT allows any loopback"
        );
    }

    #[test]
    fn a_multipart_answer_and_completion_are_read_and_written() {
        assert_eq!(
            upload_id("<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key><UploadId>abc.123</UploadId></InitiateMultipartUploadResult>"),
            Some("abc.123".into())
        );
        assert_eq!(upload_id("<Error><Code>AccessDenied</Code></Error>"), None);
        assert_eq!(
            completion(&[(1, "\"e1\"".into()), (2, "\"e2\"".into())]),
            "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"e1\"</ETag></Part><Part><PartNumber>2</PartNumber><ETag>\"e2\"</ETag></Part></CompleteMultipartUpload>"
        );
    }

    #[test]
    fn a_presigned_part_names_its_upload_and_number_and_its_key_under_the_bucket() {
        let store = OwnStore::from_settings(
            Some("s3:https://s3.example.com/team/p"),
            Some("AKID"),
            Some("secret"),
            Cleartext::Loopback,
        )
        .unwrap()
        .unwrap();
        let url = store.part("p/orders/o 1/output.tar", "u/1", 3, at(1_797_328_800));
        assert_eq!(
            url,
            "https://s3.example.com/team/p/orders/o%201/output.tar?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKID%2F20261215%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20261215T100000Z&X-Amz-Expires=3600&X-Amz-SignedHeaders=host&partNumber=3&uploadId=u%2F1&X-Amz-Signature=1a7b368e05da8c0e2f95a26ba87bb1d451769632301dfb7c24b29aaa60bede28"
        );
    }

    const AZURE_KEY: &str = "bm90LWEtcmVhbC1rZXktMDEyMzQ1Njc4OWFiY2RlZg==";

    fn azure(url: &str) -> OwnStore {
        OwnStore::from_settings(Some(url), Some("teamacct"), Some(AZURE_KEY), Cleartext::Loopback)
            .unwrap()
            .unwrap()
    }

    #[test]
    fn an_input_is_read_with_a_signature_that_lets_it_read_that_blob_alone() {
        let now = at(1_797_501_600);
        let url = azure("azure-blob:https://teamacct.blob.core.windows.net/runs/p").read("p/data/a.csv", now);
        assert!(
            url.starts_with("https://teamacct.blob.core.windows.net/runs/p/data/a.csv?se="),
            "{url}"
        );
        assert!(url.contains("&sp=r&spr=https&"), "{url}");
        assert!(!url.contains("sp=cw"), "{url}");
    }

    #[test]
    fn an_azure_sas_matches_the_one_the_azure_cli_signs() {
        assert_eq!(
            azure_sas("/blob/teamacct/runs/p/orders/o 1/output.tar", "cw", "2026-12-15T11:00:00Z", true, AZURE_KEY),
            "se=2026-12-15T11%3A00%3A00Z&sp=cw&spr=https&sv=2026-04-06&sr=b&sig=LRPID%2Bmad8bZLiEWB42fs%2Bd0pK5%2Bo5C4Yz5MdChKHa8%3D"
        );
    }

    #[test]
    fn an_azure_container_is_read_one_way_and_its_key_id_is_its_account() {
        let store = azure(" azure-blob:https://TeamAcct.blob.core.windows.net:443/runs/p ");
        assert_eq!(store.kind(), Kind::AzureBlob);
        assert_eq!(store.url(), "azure-blob:https://teamacct.blob.core.windows.net/runs/p");
        assert!(store.is(
            "azure-blob:https://teamacct.blob.core.windows.net/runs/p",
            Cleartext::Loopback
        ));
        assert!(!store.is("s3:https://teamacct.blob.core.windows.net/runs/p", Cleartext::Loopback));
        assert_eq!(store.smallest_part(), 1);
        let local = azure("azure-blob:http://127.0.0.1:10000/teamacct/runs");
        assert_eq!(local.url(), "azure-blob:http://127.0.0.1:10000/teamacct/runs");
        let why = OwnStore::from_settings(
            Some("azure-blob:https://teamacct.blob.core.windows.net/runs"),
            Some("otheracct"),
            Some(AZURE_KEY),
            Cleartext::Loopback,
        )
        .unwrap_err();
        assert!(why.contains("teamacct"), "{why}");
        let why = OwnStore::from_settings(
            Some("azure-blob:https://teamacct.blob.core.windows.net/runs"),
            Some("teamacct"),
            Some("not base64!"),
            Cleartext::Loopback,
        )
        .unwrap_err();
        assert!(why.contains("base64"), "{why}");
    }

    #[test]
    fn an_azure_upload_sends_its_blocks_and_commits_their_list_with_no_open_or_abort() {
        let store = azure("azure-blob:https://teamacct.blob.core.windows.net/runs/p");
        let key = "p/orders/o 1/output.tar";
        assert_eq!(store.open(key, at(1_797_328_800)), None);
        assert_eq!(store.abort(key, "", at(1_797_328_800)), None);
        assert_eq!(
            store.part(key, "", 3, at(1_797_328_800)),
            "https://teamacct.blob.core.windows.net/runs/p/orders/o%201/output.tar?comp=block&blockid=MDAwMDAz&se=2026-12-15T11%3A00%3A00Z&sp=cw&spr=https&sv=2026-04-06&sr=b&sig=LRPID%2Bmad8bZLiEWB42fs%2Bd0pK5%2Bo5C4Yz5MdChKHa8%3D"
        );
        assert_eq!(store.part_tag(3, None), Some("MDAwMDAz".into()));
        let commit = store.commit(key, "", &[(1, block_id(1)), (2, block_id(2))], at(1_797_328_800));
        assert_eq!(commit.method, "PUT");
        assert!(commit
            .url
            .starts_with("https://teamacct.blob.core.windows.net/runs/p/orders/o%201/output.tar?comp=blocklist&se="));
        assert_eq!(
            commit.body,
            "<?xml version=\"1.0\" encoding=\"utf-8\"?><BlockList><Latest>MDAwMDAx</Latest><Latest>MDAwMDAy</Latest></BlockList>"
        );
        assert!(store.committed(201, ""));
        assert!(!store.committed(200, ""));
        assert!(!format!("{store:?}").contains(AZURE_KEY));
    }

    #[test]
    fn an_s3_upload_opens_completes_and_aborts_its_multipart_upload() {
        let store = OwnStore::from_settings(
            Some("s3:https://s3.example.com/team/p"),
            Some("AKID"),
            Some("secret"),
            Cleartext::Loopback,
        )
        .unwrap()
        .unwrap();
        let key = "p/orders/o/output.tar";
        assert!(store
            .open(key, at(1_797_328_800))
            .is_some_and(|u| u.contains("uploads=")));
        assert!(store
            .abort(key, "u", at(1_797_328_800))
            .is_some_and(|u| u.contains("uploadId=u")));
        assert_eq!(store.part_tag(1, None), None);
        assert_eq!(store.part_tag(1, Some("\"e\"")), Some("\"e\"".into()));
        let commit = store.commit(key, "u", &[(1, "\"e\"".into())], at(1_797_328_800));
        assert_eq!(commit.method, "POST");
        assert!(commit.body.starts_with("<CompleteMultipartUpload>"));
        assert!(store.committed(200, "<CompleteMultipartUploadResult/>"));
        assert!(!store.committed(200, "<Error><Code>InternalError</Code></Error>"));
        assert_eq!(store.smallest_part(), SMALLEST_PART);
    }
}
