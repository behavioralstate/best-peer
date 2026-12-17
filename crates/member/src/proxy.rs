use std::collections::BTreeSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

use crate::image::{public, Resolve};

pub const COMMAND: &str = "proxy";
pub const ALIAS: &str = "side";
pub const PORT: u16 = 8888;
pub const SITES_VARIABLE: &str = "WINDLET_NODE_MEMBER_SITES";
pub const RELAY_PORT: u16 = 8889;
/// The host address a job's port is published on: a loopback address of the node's alone, which a host's firewall can
/// keep for the node's user, so no other process of the host reaches a job's port past the platform.
pub const RELAY_HOST: std::net::Ipv4Addr = std::net::Ipv4Addr::new(127, 77, 0, 1);
/// The network a job's door goes out on, and the host's name of its bridge, which a host's firewall names.
pub const DOORS_NETWORK: &str = "windlet-node-doors";
pub const DOORS_BRIDGE: &str = "bp-doors";
pub const JOB_PORT_VARIABLE: &str = "WINDLET_NODE_MEMBER_JOB_PORT";
pub const LOWEST_JOB_PORT: u16 = 1024;

pub fn is_site(site: &str) -> bool {
    !site.is_empty()
        && site
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')
}

const HTTPS_PORT: u16 = 443;
const MOST_HEAD: usize = 8 * 1024;
const MOST_CONNECTIONS: usize = 1024;
const MOST_RELAYED: usize = 512;
const SHORT_ID: usize = 12;
pub const REACHED: u8 = 1;
const OWN_ADDRESS_TRIES: u32 = 50;
const OWN_ADDRESS_WAIT: Duration = Duration::from_millis(100);
const WORKERS: usize = 2;
const MOST_BLOCKING: usize = 8;

#[derive(Clone, Copy, Debug)]
pub struct Bounds {
    pub head: Duration,
    pub lookup: Duration,
    pub connect: Duration,
}

impl Default for Bounds {
    fn default() -> Self {
        Self {
            head: Duration::from_secs(10),
            lookup: Duration::from_secs(10),
            connect: Duration::from_secs(10),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sites(BTreeSet<String>);

impl Sites {
    pub fn parse(text: &str) -> Result<Self, String> {
        let sites: BTreeSet<String> = text
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase)
            .collect();
        match sites.is_empty() {
            true => Err(format!("{SITES_VARIABLE} names no site")),
            false => Ok(Self(sites)),
        }
    }

    pub fn allows(&self, host: &str) -> bool {
        self.0.contains(host)
    }
}

pub type Dial = Arc<dyn Fn(SocketAddr) -> BoxFuture<'static, std::io::Result<TcpStream>> + Send + Sync>;

pub fn dial() -> Dial {
    Arc::new(|address| Box::pin(TcpStream::connect(address)))
}

#[derive(Debug, PartialEq, Eq)]
enum Asked {
    Site(String),
    Refused(u16, String),
}

fn asked(head: &[u8], sites: &Sites) -> Asked {
    let line = head.split(|b| *b == b'\r' || *b == b'\n').next().unwrap_or_default();
    let line = String::from_utf8_lossy(line);
    let mut words = line.split(' ');
    let (method, target, version) = (words.next(), words.next(), words.next());
    let well_formed = version.is_some_and(|v| v.starts_with("HTTP/1.")) && words.next().is_none();
    let (Some(method), Some(target), true) = (method, target, well_formed) else {
        return Asked::Refused(400, "this proxy reads an HTTP/1 request".into());
    };
    if !method.eq_ignore_ascii_case("CONNECT") {
        return Asked::Refused(
            403,
            "this proxy carries https alone: a job reaches a listed site over https".into(),
        );
    }
    let Some((host, port)) = target.rsplit_once(':') else {
        return Asked::Refused(400, "CONNECT names a host and a port".into());
    };
    let host = host.strip_suffix('.').unwrap_or(host).to_ascii_lowercase();
    if port.parse::<u16>() != Ok(HTTPS_PORT) || !sites.allows(&host) {
        return Asked::Refused(403, format!("{target} is not a site this order may reach"));
    }
    Asked::Site(host)
}

async fn read_head<S: AsyncRead + Unpin>(stream: &mut S) -> Option<Vec<u8>> {
    let mut head = Vec::with_capacity(512);
    let mut part = [0u8; 512];
    loop {
        let read = stream.read(&mut part).await.ok()?;
        if read == 0 {
            return None;
        }
        head.extend_from_slice(&part[..read]);
        if head.windows(4).any(|w| w == b"\r\n\r\n") {
            return Some(head);
        }
        if head.len() > MOST_HEAD {
            return None;
        }
    }
}

async fn answer<S: AsyncWrite + Unpin>(stream: &mut S, status: u16, why: &str) {
    let name = match status {
        400 => "Bad Request",
        403 => "Forbidden",
        _ => "Bad Gateway",
    };
    let body = format!("{why}\n");
    let reply = format!(
        "HTTP/1.1 {status} {name}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(reply.as_bytes()).await;
    let _ = stream.shutdown().await;
}

async fn addresses(host: &str, resolve: &Resolve, bound: Duration) -> Result<Vec<IpAddr>, (u16, String)> {
    let found = match tokio::time::timeout(bound, resolve.lookup(host)).await {
        Ok(Ok(found)) if !found.is_empty() => found,
        _ => return Err((502, format!("{host} did not resolve"))),
    };
    match found.iter().all(|ip| public(*ip)) {
        true => Ok(found),
        false => Err((403, format!("{host} resolves to an address this order may not reach"))),
    }
}

async fn connected(addresses: &[IpAddr], port: u16, dial: &Dial, bound: Duration) -> Option<TcpStream> {
    for ip in addresses {
        let address = SocketAddr::new(*ip, port);
        if let Ok(Ok(stream)) = tokio::time::timeout(bound, dial(address)).await {
            return Some(stream);
        }
    }
    None
}

async fn carry(mut job: TcpStream, sites: Arc<Sites>, resolve: Resolve, dial: Dial, bounds: Bounds) {
    let Ok(Some(head)) = tokio::time::timeout(bounds.head, read_head(&mut job)).await else {
        return answer(&mut job, 400, "this proxy reads an HTTP/1 request").await;
    };
    let host = match asked(&head, &sites) {
        Asked::Site(host) => host,
        Asked::Refused(status, why) => return answer(&mut job, status, &why).await,
    };
    let found = match addresses(&host, &resolve, bounds.lookup).await {
        Ok(found) => found,
        Err((status, why)) => return answer(&mut job, status, &why).await,
    };
    let Some(mut site) = connected(&found, HTTPS_PORT, &dial, bounds.connect).await else {
        return answer(&mut job, 502, &format!("{host} did not answer")).await;
    };
    if job
        .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
        .await
        .is_err()
    {
        return;
    }
    let end = head
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map_or(head.len(), |at| at + 4);
    if site.write_all(&head[end..]).await.is_err() {
        return;
    }
    let _ = tokio::io::copy_bidirectional(&mut job, &mut site).await;
}

pub async fn serve(listener: TcpListener, sites: Sites, resolve: Resolve, dial: Dial, bounds: Bounds) {
    let (sites, seats) = (Arc::new(sites), Arc::new(Semaphore::new(MOST_CONNECTIONS)));
    loop {
        let Ok(seat) = seats.clone().acquire_owned().await else {
            return;
        };
        let Ok((job, _)) = listener.accept().await else {
            continue;
        };
        let (sites, resolve, dial) = (sites.clone(), resolve.clone(), dial.clone());
        tokio::spawn(async move {
            let _seat = seat;
            carry(job, sites, resolve, dial, bounds).await;
        });
    }
}

pub fn short_id(container: &str) -> &str {
    container.get(..SHORT_ID).unwrap_or(container)
}

fn named_job(asked: &[u8]) -> Option<&str> {
    let (name, end) = asked.split_at_checked(SHORT_ID)?;
    let hex = name.iter().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b));
    (hex && end == b"\n").then(|| std::str::from_utf8(name).ok())?
}

pub async fn ask(relay: SocketAddr, job: &str, bound: Duration) -> Option<TcpStream> {
    let asked = async {
        let mut door = TcpStream::connect(relay).await.ok()?;
        door.write_all(format!("{job}\n").as_bytes()).await.ok()?;
        let mut told = [0u8; 1];
        door.read_exact(&mut told).await.ok()?;
        (told[0] == REACHED).then_some(door)
    };
    tokio::time::timeout(bound, asked).await.ok().flatten()
}

async fn relay(mut node: TcpStream, port: u16, resolve: Resolve, dial: Dial, bounds: Bounds) {
    let mut asked = [0u8; SHORT_ID + 1];
    if !matches!(
        tokio::time::timeout(bounds.head, node.read_exact(&mut asked)).await,
        Ok(Ok(_))
    ) {
        return;
    }
    let Some(job) = named_job(&asked) else {
        return;
    };
    let found = match tokio::time::timeout(bounds.lookup, resolve.lookup(job)).await {
        Ok(Ok(found)) if !found.is_empty() && !found.iter().any(|ip| public(*ip)) => found,
        _ => return,
    };
    let Some(mut job) = connected(&found, port, &dial, bounds.connect).await else {
        return;
    };
    if node.write_all(&[REACHED]).await.is_err() {
        return;
    }
    let _ = tokio::io::copy_bidirectional(&mut node, &mut job).await;
}

pub async fn serve_relay(
    listener: TcpListener,
    closed: IpAddr,
    port: u16,
    resolve: Resolve,
    dial: Dial,
    bounds: Bounds,
) {
    let seats = Arc::new(Semaphore::new(MOST_RELAYED));
    loop {
        let Ok(seat) = seats.clone().acquire_owned().await else {
            return;
        };
        let Ok((node, _)) = listener.accept().await else {
            continue;
        };
        if node.local_addr().map_or(true, |own| own.ip() == closed) {
            continue;
        }
        let (resolve, dial) = (resolve.clone(), dial.clone());
        tokio::spawn(async move {
            let _seat = seat;
            relay(node, port, resolve, dial, bounds).await;
        });
    }
}

async fn own_address() -> Result<IpAddr, String> {
    for _ in 0..OWN_ADDRESS_TRIES {
        if let Ok(mut found) = tokio::net::lookup_host((ALIAS, PORT)).await {
            if let Some(address) = found.find(SocketAddr::is_ipv4) {
                return Ok(address.ip());
            }
        }
        tokio::time::sleep(OWN_ADDRESS_WAIT).await;
    }
    Err(format!(
        "{ALIAS} does not resolve here, so the proxy has no address to listen on"
    ))
}

async fn listen_and_serve(sites: Option<Sites>, job_port: Option<u16>) -> Result<(), String> {
    let address = own_address().await?;
    let carrying = async {
        let Some(sites) = sites else {
            return std::future::pending().await;
        };
        let listener = TcpListener::bind((address, PORT)).await.map_err(|e| e.to_string())?;
        serve(listener, sites, Resolve::default(), dial(), Bounds::default()).await;
        Ok::<(), String>(())
    };
    let relaying = async {
        let Some(port) = job_port else {
            return std::future::pending().await;
        };
        let listener = TcpListener::bind((Ipv4Addr::UNSPECIFIED, RELAY_PORT))
            .await
            .map_err(|e| e.to_string())?;
        serve_relay(listener, address, port, Resolve::default(), dial(), Bounds::default()).await;
        Ok::<(), String>(())
    };
    tokio::try_join!(carrying, relaying).map(|_| ())
}

fn job_port_of(set: Option<String>) -> Result<Option<u16>, String> {
    let Some(set) = set else {
        return Ok(None);
    };
    match set.parse::<u16>() {
        Ok(port) if port >= LOWEST_JOB_PORT => Ok(Some(port)),
        _ => Err(format!("{JOB_PORT_VARIABLE} is not a port a job may answer on")),
    }
}

pub fn run(sites: Option<String>, job_port: Option<String>) -> Result<(), String> {
    let job_port = job_port_of(job_port)?;
    let sites = match (sites, job_port) {
        (None, Some(_)) => None,
        (sites, _) => Some(Sites::parse(&sites.unwrap_or_default())?),
    };
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(WORKERS)
        .max_blocking_threads(MOST_BLOCKING)
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?
        .block_on(listen_and_serve(sites, job_port))
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_site_is_a_host_name_and_nothing_else() {
        assert!(super::is_site("files.pythonhosted.org"));
        for not_one in ["", " ", "a.com,b.com", "a.com:443", "*.a.com", "a.com/x"] {
            assert!(!super::is_site(not_one), "{not_one}");
        }
    }

    use super::*;

    const PUBLIC: IpAddr = IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8));

    fn sites() -> Sites {
        Sites::parse("huggingface.co, PyPI.org").unwrap()
    }

    fn resolving(to: Vec<IpAddr>) -> Resolve {
        Resolve::new(move |_| {
            let to = to.clone();
            Box::pin(async move { Ok(to) })
        })
    }

    #[test]
    fn a_list_is_read_in_lowercase_and_an_empty_one_is_refused() {
        assert!(sites().allows("pypi.org") && sites().allows("huggingface.co"));
        assert!(!sites().allows("ifconfig.me"));
        for empty in ["", " , ", ","] {
            assert!(Sites::parse(empty).is_err(), "{empty:?}");
        }
    }

    #[test]
    fn a_listed_site_on_443_is_what_passes_whatever_its_case_or_final_dot() {
        for line in [
            "CONNECT huggingface.co:443 HTTP/1.1\r\n\r\n",
            "connect HuggingFace.CO:443 HTTP/1.0\r\n\r\n",
            "CONNECT huggingface.co.:443 HTTP/1.1\r\nHost: x\r\n\r\n",
        ] {
            assert_eq!(
                asked(line.as_bytes(), &sites()),
                Asked::Site("huggingface.co".into()),
                "{line}"
            );
        }
    }

    #[test]
    fn anything_else_is_refused_by_its_status() {
        for (line, status) in [
            ("CONNECT ifconfig.me:443 HTTP/1.1\r\n\r\n", 403),
            ("CONNECT huggingface.co:22 HTTP/1.1\r\n\r\n", 403),
            ("CONNECT huggingface.co:80 HTTP/1.1\r\n\r\n", 403),
            ("CONNECT huggingface.co.evil.example:443 HTTP/1.1\r\n\r\n", 403),
            ("CONNECT evil.example/huggingface.co:443 HTTP/1.1\r\n\r\n", 403),
            ("CONNECT 169.254.169.254:443 HTTP/1.1\r\n\r\n", 403),
            ("CONNECT [::1]:443 HTTP/1.1\r\n\r\n", 403),
            ("GET http://huggingface.co/ HTTP/1.1\r\n\r\n", 403),
            ("CONNECT huggingface.co HTTP/1.1\r\n\r\n", 400),
            ("CONNECT huggingface.co:443\r\n\r\n", 400),
            ("CONNECT huggingface.co:443 SPDY/3\r\n\r\n", 400),
            ("CONNECT huggingface.co:443 HTTP/1.1 more\r\n\r\n", 400),
            ("\r\n\r\n", 400),
        ] {
            assert!(
                matches!(asked(line.as_bytes(), &sites()), Asked::Refused(s, _) if s == status),
                "{line}"
            );
        }
    }

    #[tokio::test]
    async fn one_address_that_is_not_public_refuses_the_name_however_many_are() {
        let bound = Duration::from_secs(1);
        for not_public in [
            "10.0.0.5",
            "127.0.0.1",
            "169.254.169.254",
            "100.64.0.1",
            "172.17.0.1",
            "::1",
            "fe80::1",
            "::ffff:10.0.0.5",
        ] {
            let found = resolving(vec![PUBLIC, not_public.parse().unwrap()]);
            let refused = addresses("huggingface.co", &found, bound).await.unwrap_err();
            assert_eq!(refused.0, 403, "{not_public}");
        }
        assert_eq!(
            addresses("huggingface.co", &resolving(vec![PUBLIC]), bound)
                .await
                .unwrap(),
            vec![PUBLIC]
        );
    }

    #[tokio::test]
    async fn a_name_that_does_not_resolve_or_takes_too_long_is_a_502() {
        let bound = Duration::from_millis(20);
        assert_eq!(addresses("x", &resolving(vec![]), bound).await.unwrap_err().0, 502);
        let failing = Resolve::new(|_| Box::pin(async { Err(std::io::Error::other("no")) }));
        assert_eq!(addresses("x", &failing, bound).await.unwrap_err().0, 502);
        let slow = Resolve::new(|_| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(5)).await;
                Ok(vec![PUBLIC])
            })
        });
        assert_eq!(addresses("x", &slow, bound).await.unwrap_err().0, 502);
    }

    async fn proxy_to_an_echo(found: Vec<IpAddr>) -> (SocketAddr, Arc<std::sync::Mutex<Vec<SocketAddr>>>) {
        let echo = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echoing = echo.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = echo.accept().await {
                tokio::spawn(async move {
                    let (mut read, mut write) = stream.split();
                    let _ = tokio::io::copy(&mut read, &mut write).await;
                });
            }
        });
        let dialled = Arc::new(std::sync::Mutex::new(Vec::new()));
        let told = dialled.clone();
        let dial: Dial = Arc::new(move |address| {
            told.lock().unwrap().push(address);
            Box::pin(TcpStream::connect(echoing))
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let bounds = Bounds {
            head: Duration::from_millis(200),
            ..Bounds::default()
        };
        tokio::spawn(serve(listener, sites(), resolving(found), dial, bounds));
        (address, dialled)
    }

    async fn read_all(stream: &mut TcpStream) -> String {
        let mut read = Vec::new();
        let _ = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut read)).await;
        String::from_utf8_lossy(&read).to_string()
    }

    #[tokio::test]
    async fn a_listed_site_is_carried_both_ways_to_the_address_that_was_checked() {
        let (proxy, dialled) = proxy_to_an_echo(vec![PUBLIC]).await;
        let mut job = TcpStream::connect(proxy).await.unwrap();
        job.write_all(b"CONNECT huggingface.co:443 HTTP/1.1\r\nHost: huggingface.co\r\n\r\nearly")
            .await
            .unwrap();
        let mut reply = [0u8; 39];
        job.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"HTTP/1.1 200 Connection established\r\n\r\n");
        let mut early = [0u8; 5];
        job.read_exact(&mut early).await.unwrap();
        assert_eq!(&early, b"early");
        job.write_all(b"tls").await.unwrap();
        let mut echoed = [0u8; 3];
        job.read_exact(&mut echoed).await.unwrap();
        assert_eq!(&echoed, b"tls");
        assert_eq!(*dialled.lock().unwrap(), vec![SocketAddr::new(PUBLIC, 443)]);
    }

    #[tokio::test]
    async fn a_site_off_the_list_is_told_why_and_never_dialled() {
        let (proxy, dialled) = proxy_to_an_echo(vec![PUBLIC]).await;
        let mut job = TcpStream::connect(proxy).await.unwrap();
        job.write_all(b"CONNECT ifconfig.me:443 HTTP/1.1\r\n\r\n")
            .await
            .unwrap();
        let reply = read_all(&mut job).await;
        assert!(reply.starts_with("HTTP/1.1 403 Forbidden"), "{reply}");
        assert!(
            reply.contains("ifconfig.me:443 is not a site this order may reach"),
            "{reply}"
        );
        assert!(dialled.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_listed_name_that_turns_private_is_refused_and_never_dialled() {
        let (proxy, dialled) = proxy_to_an_echo(vec!["192.168.1.1".parse().unwrap()]).await;
        let mut job = TcpStream::connect(proxy).await.unwrap();
        job.write_all(b"CONNECT pypi.org:443 HTTP/1.1\r\n\r\n").await.unwrap();
        let reply = read_all(&mut job).await;
        assert!(reply.starts_with("HTTP/1.1 403"), "{reply}");
        assert!(!reply.contains("192.168"), "{reply}");
        assert!(dialled.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_head_that_never_ends_or_is_too_long_is_refused_and_its_seat_freed() {
        let (proxy, _) = proxy_to_an_echo(vec![PUBLIC]).await;
        let mut slow = TcpStream::connect(proxy).await.unwrap();
        slow.write_all(b"CONNECT").await.unwrap();
        assert!(read_all(&mut slow).await.starts_with("HTTP/1.1 400"));
        let mut long = TcpStream::connect(proxy).await.unwrap();
        long.write_all(&vec![b'a'; MOST_HEAD + 1024]).await.unwrap();
        assert!(read_all(&mut long).await.starts_with("HTTP/1.1 400"));
    }

    #[tokio::test]
    async fn no_address_that_answers_is_a_502() {
        let refused: Dial = Arc::new(|_| Box::pin(async { Err(std::io::Error::other("no")) }));
        assert!(connected(&[PUBLIC], HTTPS_PORT, &refused, Duration::from_millis(50))
            .await
            .is_none());
    }

    #[test]
    fn the_command_needs_its_list() {
        assert!(run(None, None).is_err());
        assert!(run(Some(" , ".into()), None).is_err());
        assert!(
            run(Some(" , ".into()), Some("8080".into())).is_err(),
            "an empty list is no list, port or not"
        );
    }

    #[test]
    fn a_job_port_is_one_the_job_may_bind() {
        assert_eq!(job_port_of(None), Ok(None));
        assert_eq!(job_port_of(Some("11434".into())), Ok(Some(11434)));
        for wrong in ["80", "65536", "x", ""] {
            assert!(job_port_of(Some(wrong.into())).is_err(), "{wrong}");
        }
    }

    #[test]
    fn a_job_is_named_by_twelve_lowercase_hex_digits_and_nothing_else() {
        assert_eq!(named_job(b"f68d29e9f46b\n"), Some("f68d29e9f46b"));
        for not_one in [
            &b"f68d29e9f46b"[..],
            b"F68D29E9F46B\n",
            b"f68d29e9f46g\n",
            b"gateway.host\n",
            b"10.0.0.5:22\n\n",
            b"f68d29e9f46b\r",
            b"",
        ] {
            assert_eq!(named_job(not_one), None, "{not_one:?}");
        }
    }

    #[test]
    fn a_containers_short_id_is_its_first_twelve_and_a_short_name_is_itself() {
        assert_eq!(short_id("f68d29e9f46b0123456789"), "f68d29e9f46b");
        assert_eq!(short_id("fake-2"), "fake-2");
    }

    const JOB_IP: IpAddr = IpAddr::V4(Ipv4Addr::new(172, 19, 0, 2));

    async fn relay_to_an_echo(
        found: Vec<IpAddr>,
        closed: IpAddr,
    ) -> (SocketAddr, Arc<std::sync::Mutex<Vec<SocketAddr>>>) {
        let echo = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let echoing = echo.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = echo.accept().await {
                tokio::spawn(async move {
                    let (mut read, mut write) = stream.split();
                    let _ = tokio::io::copy(&mut read, &mut write).await;
                });
            }
        });
        let dialled = Arc::new(std::sync::Mutex::new(Vec::new()));
        let told = dialled.clone();
        let dial: Dial = Arc::new(move |address| {
            told.lock().unwrap().push(address);
            Box::pin(TcpStream::connect(echoing))
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let bounds = Bounds {
            head: Duration::from_millis(200),
            ..Bounds::default()
        };
        tokio::spawn(serve_relay(listener, closed, 8080, resolving(found), dial, bounds));
        (address, dialled)
    }

    const NOT_THIS: IpAddr = IpAddr::V4(Ipv4Addr::new(172, 19, 0, 3));

    #[tokio::test]
    async fn the_node_reaches_the_job_on_its_port_and_bytes_go_both_ways() {
        let (door, dialled) = relay_to_an_echo(vec![JOB_IP], NOT_THIS).await;
        let mut job = ask(door, "f68d29e9f46b", Duration::from_secs(5)).await.unwrap();
        job.write_all(b"GET / HTTP/1.1\r\n").await.unwrap();
        let mut echoed = [0u8; 16];
        job.read_exact(&mut echoed).await.unwrap();
        assert_eq!(&echoed, b"GET / HTTP/1.1\r\n");
        assert_eq!(*dialled.lock().unwrap(), vec![SocketAddr::new(JOB_IP, 8080)]);
    }

    #[tokio::test]
    async fn a_connection_from_the_closed_network_gets_nothing() {
        let (door, dialled) = relay_to_an_echo(vec![JOB_IP], IpAddr::V4(Ipv4Addr::LOCALHOST)).await;
        assert!(ask(door, "f68d29e9f46b", Duration::from_secs(5)).await.is_none());
        assert!(dialled.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_name_that_is_no_short_id_or_reads_as_a_public_address_is_never_dialled() {
        let (door, dialled) = relay_to_an_echo(vec![JOB_IP], NOT_THIS).await;
        assert!(ask(door, "169.254.1.1", Duration::from_secs(5)).await.is_none());
        assert!(dialled.lock().unwrap().is_empty());

        let (door, dialled) = relay_to_an_echo(vec![PUBLIC], NOT_THIS).await;
        assert!(ask(door, "f68d29e9f46b", Duration::from_secs(5)).await.is_none());
        assert!(dialled.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_job_not_listening_yet_is_no_answer_and_its_seat_is_freed() {
        let refused: Dial = Arc::new(|_| Box::pin(async { Err(std::io::Error::other("no")) }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let door = listener.local_addr().unwrap();
        tokio::spawn(serve_relay(
            listener,
            NOT_THIS,
            8080,
            resolving(vec![JOB_IP]),
            refused,
            Bounds::default(),
        ));
        assert!(ask(door, "f68d29e9f46b", Duration::from_secs(5)).await.is_none());
    }
}
