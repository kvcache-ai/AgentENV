//! Guest paths need not follow the CLI host's path conventions.
use anyhow::{bail, Context, Result};

// Only drive-absolute paths opt into Windows syntax. A backslash alone
// can be part of a perfectly ordinary POSIX file name.
fn drive_separator(path: &str) -> Option<char> {
    match path.as_bytes() {
        [drive, b':', sep @ (b'/' | b'\\'), ..] if drive.is_ascii_alphabetic() => {
            Some(char::from(*sep))
        }
        _ => None,
    }
}

fn separators(path: &str) -> &'static [char] {
    if drive_separator(path).is_some() {
        &['/', '\\']
    } else {
        &['/']
    }
}

pub(super) fn ends_with_separator(path: &str) -> bool {
    path.ends_with(separators(path))
}

pub(super) fn require_absolute_remote_path(path: &str) -> Result<()> {
    if !path.starts_with('/') && drive_separator(path).is_none() {
        bail!("directory transfers require an absolute remote path: {path}");
    }
    if path.split(separators(path)).any(|part| part == "..") {
        bail!("remote path must not contain '..': {path}");
    }
    Ok(())
}

pub(super) fn normalize_remote_path(path: &str) -> &str {
    // Preserve the separator in a root: C:\ is absolute, C: is drive-relative.
    let root_len = if drive_separator(path).is_some() {
        3
    } else {
        usize::from(path.starts_with('/'))
    };
    let trimmed = path.trim_end_matches(separators(path));
    &path[..trimmed.len().max(root_len)]
}

pub(super) fn remote_file_name(path: &str) -> Result<&str> {
    normalize_remote_path(path)
        .rsplit(separators(path))
        .next()
        .filter(|name| !matches!(*name, "" | "." | ".."))
        .context("remote source must include a valid file or directory name")
}

pub(super) fn validate_remote_component(base: &str, name: &str) -> Result<()> {
    if matches!(name, "" | "." | "..")
        || name.contains('/')
        || (drive_separator(base).is_some() && name.contains(['\\', ':']))
    {
        bail!("invalid remote directory entry name: {name:?}");
    }
    Ok(())
}

pub(super) fn join_remote_component(base: &str, name: &str) -> Result<String> {
    validate_remote_component(base, name)?;
    if ends_with_separator(base) {
        return Ok(format!("{base}{name}"));
    }
    let separator = drive_separator(base).unwrap_or('/');
    Ok(format!("{base}{separator}{name}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directory_paths_require_a_root_and_reject_parent_components() {
        for path in [r"C:\", "d:/work", r"D:\work/sub", "/workspace"] {
            require_absolute_remote_path(path).unwrap();
        }
        for path in [
            "",
            "C:",
            "C:work",
            r"\work",
            r"\\server\share",
            "1:/work",
            r"C:\work\../other",
            r"d:/work/..\other",
            "/work/..",
        ] {
            assert!(require_absolute_remote_path(path).is_err(), "{path}");
        }
    }

    #[test]
    fn roots_keep_one_separator_and_have_no_download_name() {
        for (path, root) in [(r"C:\\", r"C:\"), ("d://", "d:/"), ("///", "/")] {
            assert_eq!(normalize_remote_path(path), root);
            assert_eq!(
                join_remote_component(root, "file").unwrap(),
                format!("{root}file")
            );
            assert!(remote_file_name(path).is_err());
        }
    }

    #[test]
    fn windows_entries_must_be_single_components() {
        for name in ["", ".", "..", "a/b", r"a\b", r"..\other", "D:other"] {
            assert!(join_remote_component(r"C:\work", name).is_err(), "{name}");
        }
    }

    #[test]
    fn posix_backslashes_are_literal() {
        assert_eq!(remote_file_name(r"/work/a\b").unwrap(), r"a\b");
        assert_eq!(
            join_remote_component("/work", r"a\b").unwrap(),
            r"/work/a\b"
        );
        assert!(!ends_with_separator(r"relative\"));
    }
}
