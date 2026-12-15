use std::fmt;

use sha2::{Digest, Sha256};

use crate::settings::{Cleartext, Key};

pub const STORE: &str = "BEST_PEER_MEMBER_STORE";
pub const STORE_KEY_ID: &str = "BEST_PEER_MEMBER_STORE_ACCESS_KEY_ID";
pub const STORE_SECRET: &str = "BEST_PEER_MEMBER_STORE_SECRET_ACCESS_KEY";
pub const DEFAULT_REGION: &str = "us-east-1";
/// S3 refuses to complete an upload whose parts but the last are smaller.
pub const SMALLEST_PART: u64 = 5 << 20;
pub const SIGNED_FOR_SECONDS: u64 = 3600;
pub const NOT_THIS_STORE: &str = "the node holds no key for the store its door named for the output";

const ALGORITHM: &str = "AWS4-HMAC-SHA256";
const UNSIGNED: &str = "UNSIGNED-PAYLOAD";

/// A store the member holds the key to: an S3-compatible bucket named on the machine with its key, never anywhere else.
/// The member signs its own requests to it, and writes to it only when its door names this same store.
#[derive(Clone)]
pub struct OwnStore {
    endpoint: String,
    host: String,
    bucket: String,
    prefix: String,
    region: String,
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

/// The parts of a store's URL, written one way: https://<host>[:<port>]/<bucket>[/<prefix>]?region=<region>.
#[derive(Debug, PartialEq, Eq)]
pub struct Where {
    pub endpoint: String,
    pub host: String,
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
        format!("{}/{}{}?region={}", self.endpoint, self.bucket, prefix, self.region)
    }
}

/// Reads a store's URL, or says why it is not one, naming `name`.
pub fn locate(text: &str, name: &str, cleartext: Cleartext) -> Result<Where, String> {
    let shape = format!("{name}={text:?} is not a store: write https://<endpoint>/<bucket>[/<prefix>]?region=<region>");
    let text = text.trim();
    let (scheme, rest) = text.split_once("://").ok_or_else(|| shape.clone())?;
    let scheme = scheme.to_ascii_lowercase();
    if scheme != "https" && !(scheme == "http" && cleartext.allows(text)) {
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
    let mut parts = path.split('/').filter(|p| !p.is_empty());
    let bucket = parts.next().unwrap_or("").to_string();
    if !bucket_name(&bucket) {
        return Err(format!(
            "{shape}: its path's first part is the bucket, 3 to 63 of a-z 0-9 . - starting and ending with a letter or digit"
        ));
    }
    let prefix: Vec<&str> = parts.collect();
    if prefix.iter().any(|p| !prefix_part(p)) {
        return Err(format!(
            "{shape}: each part of the prefix is 1 to 63 of A-Z a-z 0-9 . _ -, never . or .."
        ));
    }
    let mut region = DEFAULT_REGION.to_string();
    for pair in query.unwrap_or("").split('&').filter(|p| !p.is_empty()) {
        match pair.split_once('=') {
            Some(("region", given)) if region_name(given) => region = given.to_string(),
            _ => {
                return Err(format!(
                    "{shape}: the one query it takes is region, 1 to 32 of a-z 0-9 -"
                ))
            }
        }
    }
    Ok(Where {
        endpoint: format!("{scheme}://{host}"),
        host,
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

impl OwnStore {
    /// The store the machine names with its key: all three settings, or none of them.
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
                    return Err(format!("{STORE_KEY_ID} is not an access key id"));
                }
                Ok(Some(OwnStore {
                    endpoint: at.endpoint,
                    host: at.host,
                    bucket: at.bucket,
                    prefix: at.prefix,
                    region: at.region,
                    key_id,
                    secret: Key::new(secret),
                }))
            }
            _ => Err(format!(
                "{STORE}, {STORE_KEY_ID} and {STORE_SECRET} name the node's own store together: set all three, or none"
            )),
        }
    }

    pub fn url(&self) -> String {
        Where {
            endpoint: self.endpoint.clone(),
            host: self.host.clone(),
            bucket: self.bucket.clone(),
            prefix: self.prefix.clone(),
            region: self.region.clone(),
        }
        .url()
    }

    /// Whether the door's store is this one: the same URL, however it was written.
    pub fn is(&self, door: &str, cleartext: Cleartext) -> bool {
        locate(door, "store", cleartext).is_ok_and(|at| at.url() == self.url())
    }

    /// Whether `key` is under the store's prefix, so a door can never have the node write elsewhere in the bucket.
    pub fn holds(&self, key: &str) -> bool {
        let under = self.prefix.is_empty() || key.starts_with(&format!("{}/", self.prefix));
        under
            && !key.is_empty()
            && key.len() <= 1024
            && key.split('/').all(|p| !p.is_empty() && p != "." && p != "..")
            && key.bytes().all(|c| c.is_ascii_graphic())
    }

    /// A URL that does `method` on `key` for [`SIGNED_FOR_SECONDS`], signed with the store's key.
    pub fn presign(&self, method: &str, key: &str, query: &[(&str, &str)], now: time::OffsetDateTime) -> String {
        let path = format!("/{}/{}", self.bucket, encode(key, false));
        let signed = presign(
            method,
            &self.host,
            &path,
            query,
            &Credential {
                key_id: &self.key_id,
                secret: self.secret.expose(),
                region: &self.region,
            },
            now,
            SIGNED_FOR_SECONDS,
        );
        format!("{}{path}?{signed}", self.endpoint)
    }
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
            Some(" https://S3.Example.com:443/team/runs/a?region=eu-west-1 "),
            Some("AKID"),
            Some("secret"),
            Cleartext::Loopback,
        )
        .unwrap()
        .unwrap();
        assert_eq!(store.url(), "https://s3.example.com/team/runs/a?region=eu-west-1");
        assert!(store.is(
            "https://s3.example.com/team/runs/a?region=eu-west-1",
            Cleartext::Loopback
        ));
        assert!(!store.is("https://s3.example.com/team/runs?region=eu-west-1", Cleartext::Loopback));
        assert!(!store.is(
            "https://s3.example.com/other/runs/a?region=eu-west-1",
            Cleartext::Loopback
        ));
        assert!(store.holds("runs/a/orders/o-1/output.tar"));
        assert!(!store.holds("runs/b/orders/o-1/output.tar"), "outside its prefix");
        assert!(!store.holds("runs/a/../b/x"), "no climbing out");
        let plain = OwnStore::from_settings(
            Some("https://store.example.org/bucket-1"),
            Some("k"),
            Some("s"),
            Cleartext::Loopback,
        )
        .unwrap()
        .unwrap();
        assert_eq!(plain.url(), "https://store.example.org/bucket-1?region=us-east-1");
        assert!(format!("{plain:?}").contains("not shown") && !format!("{plain:?}").contains("\"s\""));
    }

    #[test]
    fn a_store_named_in_part_or_badly_is_refused_naming_its_setting() {
        assert!(OwnStore::from_settings(None, None, None, Cleartext::Loopback)
            .unwrap()
            .is_none());
        for (url, id, secret) in [
            (Some("https://s3.example.com/team"), None, Some("s")),
            (Some("https://s3.example.com/team"), Some("k"), None),
            (None, Some("k"), Some("s")),
        ] {
            let why = OwnStore::from_settings(url, id, secret, Cleartext::Loopback).unwrap_err();
            assert!(why.contains("set all three"), "{why}");
        }
        for bad in [
            "http://s3.example.com/team",
            "https://user:pw@s3.example.com/team",
            "https://s3.example.com/",
            "https://s3.example.com/Team",
            "https://s3.example.com/team/../x",
            "https://s3.example.com/team?region=EU",
            "https://s3.example.com/team?other=1",
            "https://s3.example.com/team#x",
            "s3.example.com/team",
        ] {
            let why = OwnStore::from_settings(Some(bad), Some("k"), Some("s"), Cleartext::Loopback).unwrap_err();
            assert!(why.starts_with(STORE), "{bad}: {why}");
        }
        assert!(
            OwnStore::from_settings(
                Some("http://127.0.0.1:9000/team"),
                Some("k"),
                Some("s"),
                Cleartext::Loopback
            )
            .is_ok(),
            "http to a loopback store, as BEST_PEER_MEMBER_CLEARTEXT allows any loopback"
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
            Some("https://s3.example.com/team/p"),
            Some("AKID"),
            Some("secret"),
            Cleartext::Loopback,
        )
        .unwrap()
        .unwrap();
        let url = store.presign(
            "PUT",
            "p/orders/o 1/output.tar",
            &[("partNumber", "3"), ("uploadId", "u/1")],
            at(1_797_328_800),
        );
        assert_eq!(
            url,
            "https://s3.example.com/team/p/orders/o%201/output.tar?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKID%2F20261215%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20261215T100000Z&X-Amz-Expires=3600&X-Amz-SignedHeaders=host&partNumber=3&uploadId=u%2F1&X-Amz-Signature=1a7b368e05da8c0e2f95a26ba87bb1d451769632301dfb7c24b29aaa60bede28"
        );
    }
}
