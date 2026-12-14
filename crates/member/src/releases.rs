use std::time::Duration;

use futures::StreamExt;

use crate::settings::Cleartext;

const MOST_LATEST_BYTES: usize = 128;
const REDIRECTS: usize = 3;

pub async fn latest(releases: &str, cleartext: Cleartext, bound: Duration) -> Result<String, String> {
    let url = format!("{releases}/latest");
    if !cleartext.allows(&url) {
        return Err(
            "BEST_PEER_MEMBER_RELEASES is not https, and BEST_PEER_MEMBER_CLEARTEXT does not allow http to its host"
                .into(),
        );
    }
    let client = reqwest::Client::builder()
        .connect_timeout(bound)
        .redirect(reqwest::redirect::Policy::custom(move |attempt| {
            if attempt.previous().len() > REDIRECTS || !cleartext.allows(attempt.url().as_str()) {
                attempt.stop()
            } else {
                attempt.follow()
            }
        }))
        .user_agent(concat!("best-peer-member/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|e| format!("the HTTP client could not be made: {e}"))?;
    let read = async {
        let response = client
            .get(&url)
            .send()
            .await
            .map_err(|e| format!("the releases could not be reached: {}", e.without_url()))?;
        if response.status() != reqwest::StatusCode::OK {
            return Err(format!(
                "the releases answered latest with {}",
                response.status().as_u16()
            ));
        }
        let mut body = response.bytes_stream();
        let mut text = Vec::new();
        while let Some(chunk) = body.next().await {
            text.extend_from_slice(&chunk.map_err(|e| format!("latest could not be read: {}", e.without_url()))?);
            if text.len() > MOST_LATEST_BYTES {
                return Err("latest is longer than a build's sha".into());
            }
        }
        Ok(text)
    };
    let text = tokio::time::timeout(bound, read)
        .await
        .map_err(|_| "the releases did not answer within the call's bound".to_string())??;
    let build = String::from_utf8_lossy(&text).trim().to_string();
    if build.len() == 40 && build.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
        Ok(build)
    } else {
        Err("latest does not name a build by its sha".into())
    }
}

pub fn upgrade(releases: Option<&str>) -> String {
    match releases {
        Some(_) => {
            "the install command from BEST_PEER_MEMBER_RELEASES, run as root with BEST_PEER_MEMBER_RELEASES given to sh"
                .into()
        }
        None => "the install command the node was installed with, run again as root".into(),
    }
}
