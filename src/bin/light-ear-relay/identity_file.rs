//! One persistent Ed25519 identity per relay. Publish only a complete key file,
//! and never replace an existing identity, even on simultaneous first starts.
use anyhow::{Context, Result, bail, ensure};
use libp2p::identity::{self, ed25519};
use std::{
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    path::Path,
};
use zeroize::Zeroizing;

#[cfg(windows)]
#[path = "identity_windows.rs"]
mod windows;

pub(super) fn load_or_create(path: &Path) -> Result<identity::Keypair> {
    load(path).with_context(|| format!("cannot use relay identity file {}", path.display()))
}

fn load(path: &Path) -> Result<identity::Keypair> {
    match open(path) {
        Ok(file) => return decode(file),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }

    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut temp = tempfile::Builder::new()
        .prefix(".light-ear-identity-")
        .make_in(parent, create_private)
        .context("could not create a private file in the identity directory")?;
    check_file(temp.as_file())?;
    let key = ed25519::Keypair::generate();
    temp.write_all(&*Zeroizing::new(key.to_bytes()))?;
    temp.as_file().sync_all()?;
    match temp.into_temp_path().persist_noclobber(path) {
        Ok(()) => {
            #[cfg(unix)]
            File::open(parent)?.sync_all()?;
            eprintln!(
                "Created a new relay identity. Back up the private key and share only the public relay address."
            );
            Ok(key.into())
        }
        Err(e) if e.error.kind() == io::ErrorKind::AlreadyExists => decode(open(path)?),
        Err(e) => Err(e.error.into()),
    }
}

fn open(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        options.custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT);
    }
    options.open(path)
}

#[cfg(unix)]
fn create_private(path: &Path) -> io::Result<File> {
    use std::os::unix::fs::OpenOptionsExt;
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}

#[cfg(windows)]
use windows::create_private;

fn check_file(file: &File) -> Result<()> {
    let meta = file.metadata()?;
    ensure!(meta.is_file(), "expected a regular private key file");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        ensure!(
            meta.permissions().mode() & 0o077 == 0,
            "relay key is accessible to other users. Restrict permissions to 0600"
        );
    }
    #[cfg(windows)]
    windows::check_private(file, &meta)?;
    Ok(())
}

fn decode(mut file: File) -> Result<identity::Keypair> {
    check_file(&file)?;
    // libp2p checks the public half against the private half. Bound the read
    // and reject truncated or appended data instead of changing the peer ID.
    let mut bytes = Zeroizing::new([0u8; 64]);
    file.read_exact(&mut *bytes)
        .context("incomplete Ed25519 key file")?;
    ensure!(
        file.read(&mut [0])? == 0,
        "unexpected data after Ed25519 key"
    );
    if bytes[1..32].iter().all(|b| *b == 0) {
        bail!("insecure relay identity. Generate a new key in a separate file");
    }
    ed25519::Keypair::try_from_bytes(&mut *bytes)
        .map(Into::into)
        .map_err(|_| anyhow::anyhow!("invalid Ed25519 key. Restore a trusted backup"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Cli;
    use clap::Parser;
    use std::fs;

    #[test]
    fn cli_rejects_legacy_seed_and_accepts_a_key_path() {
        let default = Cli::try_parse_from(["relay"]).unwrap();
        assert_eq!(default.identity_file, Path::new("relay.key"));
        let custom = Cli::try_parse_from(["relay", "--identity-file", "west.key"]).unwrap();
        assert_eq!(custom.identity_file, Path::new("west.key"));
        assert!(Cli::try_parse_from(["relay", "--secret-key-seed", "0"]).is_err());
    }

    #[test]
    fn unique_relay_identities_survive_restarts() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("relay.key");
        let first = load_or_create(&path)?;
        check_file(&open(&path)?)?;
        let signature = first.sign(b"test relay")?;
        let restarted = load_or_create(&path)?.public();
        assert_eq!(first.public().to_peer_id(), restarted.to_peer_id());
        assert!(restarted.verify(b"test relay", &signature));
        let other = load_or_create(&dir.path().join("other.key"))?;
        assert_ne!(restarted.to_peer_id(), other.public().to_peer_id());
        Ok(())
    }

    #[test]
    fn concurrent_starts_use_the_same_complete_file() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("shared.key");
        let barrier = std::sync::Barrier::new(6);
        std::thread::scope(|scope| {
            let threads: Vec<_> = (0..6)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        load_or_create(&path).unwrap().public().to_peer_id()
                    })
                })
                .collect();
            let ids: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
            assert!(ids.iter().all(|id| *id == ids[0]));
        });
        assert_eq!(fs::read_dir(dir.path())?.count(), 1);
        Ok(())
    }

    #[test]
    fn invalid_files_are_never_replaced() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("bad.key");
        load_or_create(&path)?;
        let mut changed = fs::read(&path)?;
        changed[0] ^= 1;
        let legacy = identity::Keypair::ed25519_from_bytes([0u8; 32])?
            .try_into_ed25519()?
            .to_bytes()
            .to_vec();
        for data in [vec![], vec![1; 32], changed, vec![2; 65], legacy] {
            fs::write(&path, &data)?;
            assert!(load_or_create(&path).is_err());
            assert!(fs::read(&path)? == data);
        }
        assert!(load_or_create(dir.path()).is_err());
        assert!(load_or_create(&dir.path().join("missing/relay.key")).is_err());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn rejects_public_files_and_symlinks() -> Result<()> {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("relay.key");
        load_or_create(&path)?;
        assert_eq!(fs::metadata(&path)?.permissions().mode() & 0o777, 0o600);
        let link = dir.path().join("link.key");
        symlink(&path, &link)?;
        assert!(load_or_create(&link).is_err());
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644))?;
        assert!(load_or_create(&path).is_err());
        Ok(())
    }
}
