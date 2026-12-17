use std::collections::HashSet;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

pub const LAND: &str = "/land";
pub const SCRATCH: &str = ".tmp";
pub const MOST_NAME: usize = 200;
pub const MOST_SEEN: usize = 4096;
pub const MOST_WAITING: usize = 64;
pub const NOT_PLAIN: &str = "not taken: a name is at most 200 of A-Z a-z 0-9 . _ - with no leading dot";
pub const NOT_A_FILE: &str = "not taken: only a regular file is, never a directory, a link or a device";
pub const NOT_READABLE: &str = "not taken: others cannot read it; give it a mode such as 0644 before the rename";
pub const LANDED_ALREADY: &str =
    "not taken: this name has landed, and a landed file is never replaced; give it another name";
pub const NOT_MOVED: &str = "not taken: the node could not move it";
pub const NOT_OPENED: &str = "dropped: the node could not read it once it was taken";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Dirs {
    pub land: PathBuf,
    pub taken: PathBuf,
}

impl Dirs {
    pub fn of(disk: &Path) -> Self {
        Self {
            land: disk.join("land"),
            taken: disk.join("peer").join("taken"),
        }
    }

    pub fn lay_out(&self) -> std::io::Result<()> {
        let scratch = self.land.join(SCRATCH);
        if !self.land.is_dir() {
            std::fs::create_dir(&self.land)?;
            std::fs::set_permissions(&self.land, std::fs::Permissions::from_mode(0o777))?;
        }
        for (dir, mode) in [(&scratch, 0o777), (&self.taken, 0o700)] {
            std::fs::create_dir(dir)?;
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode))?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
pub struct Names {
    pub waiting: HashSet<String>,
    pub stored: HashSet<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Seen {
    Taken(String),
    Left { name: String, why: &'static str },
}

#[derive(Debug, PartialEq, Eq)]
pub enum Unopened {
    Never,
    Later,
}

pub fn plain(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MOST_NAME
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

pub fn sweep(dirs: &Dirs, names: &Names) -> Vec<Seen> {
    let mut seen = Vec::new();
    let Ok(entries) = std::fs::read_dir(&dirs.land) else {
        return seen;
    };
    let mut room = MOST_WAITING.saturating_sub(names.waiting.len());
    for entry in entries.flatten().take(MOST_SEEN) {
        let raw = entry.file_name();
        if raw.as_bytes().first() == Some(&b'.') {
            continue;
        }
        let left = |why| Seen::Left {
            name: shown(&raw.to_string_lossy()),
            why,
        };
        let Some(name) = raw.to_str().filter(|n| plain(n)) else {
            seen.push(left(NOT_PLAIN));
            continue;
        };
        if names.waiting.contains(name) {
            continue;
        }
        if names.stored.contains(name) {
            seen.push(left(LANDED_ALREADY));
            continue;
        }
        let Ok(meta) = std::fs::symlink_metadata(entry.path()) else {
            continue;
        };
        if !meta.is_file() {
            seen.push(left(NOT_A_FILE));
        } else if meta.mode() & 0o004 == 0 {
            seen.push(left(NOT_READABLE));
        } else if room > 0 {
            match std::fs::rename(entry.path(), dirs.taken.join(name)) {
                Ok(()) => {
                    room -= 1;
                    seen.push(Seen::Taken(name.to_string()));
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => seen.push(left(NOT_MOVED)),
            }
        }
    }
    seen
}

pub fn open(path: &Path) -> Result<(std::fs::File, u64), Unopened> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(path)
        .map_err(|e| unopened(&e))?;
    let meta = file.metadata().map_err(|e| unopened(&e))?;
    if !meta.is_file() {
        return Err(Unopened::Never);
    }
    Ok((file, meta.len()))
}

fn unopened(error: &std::io::Error) -> Unopened {
    use rustix::io::Errno;
    let never = [
        Errno::LOOP,
        Errno::NXIO,
        Errno::NODEV,
        Errno::NOENT,
        Errno::ACCESS,
        Errno::PERM,
    ]
    .map(|e| Some(e.raw_os_error()));
    if never.contains(&error.raw_os_error()) {
        Unopened::Never
    } else {
        Unopened::Later
    }
}

pub fn shown(name: &str) -> String {
    name.chars().take(MOST_NAME).flat_map(char::escape_default).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    fn dirs() -> (PathBuf, Dirs) {
        let root = std::env::temp_dir().join(format!("windlet-node-member-land-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(root.join("peer")).unwrap();
        let dirs = Dirs::of(&root);
        dirs.lay_out().unwrap();
        (root, dirs)
    }

    fn file(dirs: &Dirs, name: &str, mode: u32) {
        let path = dirs.land.join(name);
        std::fs::write(&path, b"bytes").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().mode() & 0o777
    }

    #[test]
    fn the_job_may_write_in_land_and_never_in_taken() {
        let (_root, dirs) = dirs();
        assert_eq!(mode(&dirs.land), 0o777);
        assert_eq!(mode(&dirs.land.join(SCRATCH)), 0o777);
        assert_eq!(mode(&dirs.taken), 0o700);
    }

    #[test]
    fn a_finished_file_moves_out_of_the_jobs_reach_and_a_dot_name_stays() {
        let (_root, dirs) = dirs();
        file(&dirs, "clip-1.mp4", 0o644);
        file(&dirs, ".half", 0o644);
        std::fs::write(dirs.land.join(SCRATCH).join("clip-2.mp4"), b"half").unwrap();

        assert_eq!(
            sweep(&dirs, &Names::default()),
            vec![Seen::Taken("clip-1.mp4".to_string())]
        );
        assert!(dirs.taken.join("clip-1.mp4").exists());
        assert!(!dirs.land.join("clip-1.mp4").exists());
        assert!(dirs.land.join(".half").exists());
        assert!(dirs.land.join(SCRATCH).join("clip-2.mp4").exists());
    }

    #[test]
    fn a_link_a_directory_a_pipe_and_a_private_file_are_left_each_saying_why() {
        let (_root, dirs) = dirs();
        symlink("/etc/passwd", dirs.land.join("link")).unwrap();
        std::fs::create_dir(dirs.land.join("dir")).unwrap();
        rustix::fs::mknodat(
            rustix::fs::CWD,
            dirs.land.join("pipe"),
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::from_raw_mode(0o644),
            0,
        )
        .unwrap();
        file(&dirs, "private", 0o600);

        let mut seen = sweep(&dirs, &Names::default());
        seen.sort_by_key(|s| format!("{s:?}"));
        let left = |name: &str, why| Seen::Left {
            name: name.to_string(),
            why,
        };
        let mut expected = vec![
            left("link", NOT_A_FILE),
            left("dir", NOT_A_FILE),
            left("pipe", NOT_A_FILE),
            left("private", NOT_READABLE),
        ];
        expected.sort_by_key(|s| format!("{s:?}"));
        assert_eq!(seen, expected);
        assert_eq!(std::fs::read_dir(&dirs.taken).unwrap().count(), 0);
    }

    #[test]
    fn a_name_past_the_rule_is_left_shown_without_what_moves_a_terminal() {
        let (_root, dirs) = dirs();
        file(&dirs, "no spaces\u{1b}[2J", 0o644);
        assert_eq!(
            sweep(&dirs, &Names::default()),
            vec![Seen::Left {
                name: "no spaces\\u{1b}[2J".to_string(),
                why: NOT_PLAIN
            }]
        );
    }

    #[test]
    fn a_name_in_hand_waits_and_one_stored_is_never_replaced() {
        let (_root, dirs) = dirs();
        file(&dirs, "waits", 0o644);
        file(&dirs, "stored", 0o644);
        let names = Names {
            waiting: HashSet::from(["waits".to_string()]),
            stored: HashSet::from(["stored".to_string()]),
        };
        assert_eq!(
            sweep(&dirs, &names),
            vec![Seen::Left {
                name: "stored".to_string(),
                why: LANDED_ALREADY
            }]
        );
        assert!(dirs.land.join("waits").exists() && dirs.land.join("stored").exists());
    }

    #[test]
    fn a_taken_link_or_pipe_is_never_opened_as_a_file() {
        let (root, _dirs) = dirs();
        symlink("/etc/passwd", root.join("link")).unwrap();
        assert_eq!(open(&root.join("link")).unwrap_err(), Unopened::Never);
        rustix::fs::mknodat(
            rustix::fs::CWD,
            root.join("pipe"),
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::from_raw_mode(0o644),
            0,
        )
        .unwrap();
        assert_eq!(open(&root.join("pipe")).unwrap_err(), Unopened::Never);
        std::fs::write(root.join("file"), b"12345").unwrap();
        assert_eq!(open(&root.join("file")).unwrap().1, 5);
    }

    #[test]
    fn a_file_is_given_up_only_when_opening_it_can_never_work() {
        use rustix::io::Errno;
        for later in [Errno::MFILE, Errno::NFILE, Errno::IO, Errno::NOMEM] {
            let error = std::io::Error::from_raw_os_error(later.raw_os_error());
            assert_eq!(unopened(&error), Unopened::Later, "{error}");
        }
        for never in [Errno::ACCESS, Errno::PERM, Errno::LOOP] {
            let error = std::io::Error::from_raw_os_error(never.raw_os_error());
            assert_eq!(unopened(&error), Unopened::Never, "{error}");
        }
    }

    #[test]
    fn past_what_may_wait_a_file_stays_in_land_where_its_job_still_sees_it() {
        let (_root, dirs) = dirs();
        for n in 0..3 {
            file(&dirs, &format!("clip-{n}"), 0o644);
        }
        let names = Names {
            waiting: (1..MOST_WAITING).map(|n| format!("held-{n}")).collect(),
            stored: HashSet::new(),
        };
        let seen = sweep(&dirs, &names);
        assert_eq!(seen.len(), 1);
        assert!(matches!(&seen[0], Seen::Taken(_)));
        assert_eq!(std::fs::read_dir(&dirs.taken).unwrap().count(), 1);
        assert_eq!(
            std::fs::read_dir(&dirs.land).unwrap().count(),
            3,
            "two files and its .tmp"
        );
    }

    #[test]
    fn with_no_room_a_file_that_is_never_taken_is_still_said() {
        let (_root, dirs) = dirs();
        symlink("/etc/passwd", dirs.land.join("link")).unwrap();
        file(&dirs, "clip", 0o644);
        let names = Names {
            waiting: (0..MOST_WAITING).map(|n| format!("held-{n}")).collect(),
            stored: HashSet::new(),
        };
        assert_eq!(
            sweep(&dirs, &names),
            vec![Seen::Left {
                name: "link".to_string(),
                why: NOT_A_FILE
            }]
        );
        assert!(dirs.land.join("clip").exists());
    }

    #[test]
    fn a_plain_name_is_one_short_segment_of_the_platforms_letters() {
        assert!(plain("clip-1_final.mp4"));
        for no in ["", ".hidden", "a/b", "..", "a b", "é", &"x".repeat(MOST_NAME + 1)] {
            assert!(!plain(no), "{no}");
        }
    }
}
