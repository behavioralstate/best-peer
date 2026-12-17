use std::path::Path;

pub fn free_under(dir: &Path) -> Option<u64> {
    let stat = rustix::fs::statvfs(dir).ok()?;
    Some(stat.f_bavail.saturating_mul(stat.f_frsize))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_free_disk_is_what_the_file_system_says_of_a_directory_and_nothing_for_one_that_is_not_there() {
        assert!(free_under(&std::env::temp_dir()).is_some_and(|free| free > 0));
        assert_eq!(free_under(Path::new("/nonexistent-windlet-node-member-dir")), None);
    }
}
