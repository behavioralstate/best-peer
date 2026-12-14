use std::io::{Read, Write};
use std::path::{Path, PathBuf};

const MOST_READ_BYTES: u64 = 64 * 1024;
const MOST_REASON_CHARS: usize = 200;

#[derive(Clone, Debug)]
pub struct Upgrades {
    dir: PathBuf,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Seen {
    pub pending: Option<String>,
    pub failed: bool,
    pub last_failed: Option<String>,
    pub refused: Option<(String, String)>,
}

pub fn is_build(text: &str) -> bool {
    text.len() == 40 && text.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl Upgrades {
    pub fn at(data: &Path) -> Option<Self> {
        let dir = data.join("upgrade");
        std::fs::symlink_metadata(&dir)
            .is_ok_and(|m| m.is_dir())
            .then_some(Self { dir })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn look(&self, wanted: Option<&str>) -> Seen {
        let pending = self
            .read("pending")
            .map(|p| p.trim().to_string())
            .filter(|p| is_build(p));
        let put_back = self.read("failed").unwrap_or_default();
        let failed = wanted.is_some_and(|w| put_back.lines().any(|line| line.trim() == w));
        let last_failed = put_back
            .lines()
            .map(str::trim)
            .rfind(|line| is_build(line))
            .map(str::to_string);
        let refused = self.read("refused").and_then(|text| {
            let _ = std::fs::remove_file(self.dir.join("refused"));
            let text = text.trim();
            let (build, why) = text.split_once(' ').unwrap_or((text, ""));
            is_build(build).then(|| {
                let why: String = why
                    .trim()
                    .chars()
                    .filter(|c| !c.is_control())
                    .take(MOST_REASON_CHARS)
                    .collect();
                (build.to_string(), why)
            })
        });
        Seen {
            pending,
            failed,
            last_failed,
            refused,
        }
    }

    pub fn request(&self, build: &str) -> std::io::Result<()> {
        self.write("wanted", build)
    }

    pub fn withdraw(&self) {
        let _ = std::fs::remove_file(self.dir.join("wanted"));
    }

    pub fn accept(&self, build: &str) -> std::io::Result<()> {
        self.write("accepted", build)
    }

    fn read(&self, name: &str) -> Option<String> {
        let path = self.dir.join(name);
        if !std::fs::symlink_metadata(&path).is_ok_and(|m| m.is_file()) {
            return None;
        }
        let mut text = String::new();
        std::fs::File::open(&path)
            .ok()?
            .take(MOST_READ_BYTES)
            .read_to_string(&mut text)
            .ok()?;
        Some(text)
    }

    fn write(&self, name: &str, text: &str) -> std::io::Result<()> {
        let partial = self.dir.join(format!(".{name}.partial"));
        let _ = std::fs::remove_file(&partial);
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&partial)?;
        file.write_all(format!("{text}\n").as_bytes())?;
        file.sync_all()?;
        std::fs::rename(&partial, self.dir.join(name))
    }
}
