//! Authenticated DSN encryption. The deployment key never lives in metadata.
use anyhow::{Context, Result, ensure};
use ring::{
    aead,
    rand::{SecureRandom as _, SystemRandom},
};
use std::{
    io::{Read as _, Write as _},
    os::unix::fs::{MetadataExt as _, OpenOptionsExt as _},
    path::Path,
};

pub struct Vault(aead::LessSafeKey);
static VAULT: std::sync::OnceLock<Vault> = std::sync::OnceLock::new();
pub fn initialize() -> Result<()> {
    VAULT
        .set(Vault::load()?)
        .map_err(|_| anyhow::anyhow!("credential vault already initialized"))
}
pub fn vault() -> Result<&'static Vault> {
    VAULT.get().context("credential vault not initialized")
}
pub fn source(row: &tokio_postgres::Row) -> Result<String> {
    vault()?.row(row)
}

impl Vault {
    pub fn load() -> Result<Self> {
        Self::read(Path::new(
            &std::env::var("PGDERIVE_CREDENTIAL_KEY_FILE")
                .context("PGDERIVE_CREDENTIAL_KEY_FILE is required")?,
        ))
    }
    fn read(path: &Path) -> Result<Self> {
        let file = std::fs::File::open(path).context("cannot open credential key file")?;
        let metadata = file.metadata()?;
        ensure!(
            metadata.is_file() && metadata.mode().trailing_zeros() >= 6,
            "credential key must be a private regular file (mode 0400 or 0600)"
        );
        let mut bytes = Vec::new();
        file.take(33).read_to_end(&mut bytes)?;
        let result = Self::new(&bytes);
        bytes.fill(0);
        result
    }
    fn new(bytes: &[u8]) -> Result<Self> {
        let key = aead::UnboundKey::new(&aead::AES_256_GCM, bytes)
            .map_err(|_| anyhow::anyhow!("credential key must contain exactly 32 random bytes"))?;
        Ok(Self(aead::LessSafeKey::new(key)))
    }
    pub fn seal(&self, org: &str, id: i64, dsn: &str) -> Result<Vec<u8>> {
        let mut nonce = [0; aead::NONCE_LEN];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| anyhow::anyhow!("credential nonce generation failed"))?;
        let mut ciphertext = dsn.as_bytes().to_vec();
        self.0
            .seal_in_place_append_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(context(org, id)?),
                &mut ciphertext,
            )
            .map_err(|_| anyhow::anyhow!("credential encryption failed"))?;
        let mut envelope = vec![1];
        envelope.extend(nonce);
        envelope.extend(ciphertext);
        Ok(envelope)
    }
    pub fn open(&self, org: &str, id: i64, envelope: &[u8]) -> Result<String> {
        ensure!(
            envelope.len() >= 29 && envelope.first() == Some(&1),
            "invalid encrypted credential"
        );
        let nonce = aead::Nonce::try_assume_unique_for_key(&envelope[1..13])
            .map_err(|_| anyhow::anyhow!("invalid credential nonce"))?;
        let mut ciphertext = envelope[13..].to_vec();
        let plaintext = self
            .0
            .open_in_place(nonce, aead::Aad::from(context(org, id)?), &mut ciphertext)
            .map_err(|_| anyhow::anyhow!("credential authentication failed"))?;
        let result = String::from_utf8(plaintext.to_vec()).context("invalid decrypted credential");
        ciphertext.fill(0);
        result
    }
    pub fn row(&self, row: &tokio_postgres::Row) -> Result<String> {
        self.open(
            row.get("credential_org"),
            row.get("credential_id"),
            row.get("credential"),
        )
    }
}
fn context(org: &str, id: i64) -> Result<Vec<u8>> {
    Ok(serde_json::to_vec(&("pgderive/connection/v1", org, id))?)
}

pub fn password(dsn: &str, password: &str) -> Result<String> {
    let mut url = url::Url::parse(dsn)?;
    url.set_password(Some(password))
        .map_err(|()| anyhow::anyhow!("invalid credential URL"))?;
    Ok(url.into())
}

/// Local Compose only: persist a random key outside `PostgreSQL`, never overwrite it.
pub fn initialize_local_key() -> Result<()> {
    create_key(
        Path::new(&std::env::var("PGDERIVE_CREDENTIAL_KEY_FILE")?),
        Some(10001),
    )
}
fn create_key(path: &Path, owner: Option<u32>) -> Result<()> {
    if path.exists() {
        Vault::read(path)?;
        return Ok(());
    }
    let mut random = [0; 16];
    SystemRandom::new()
        .fill(&mut random)
        .map_err(|_| anyhow::anyhow!("key filename generation failed"))?;
    let temporary = path.with_extension(format!("{:x}.pending", u128::from_be_bytes(random)));
    let prepared = prepare_key(&temporary, owner);
    if let Err(error) = prepared {
        let _ = std::fs::remove_file(&temporary);
        return Err(error);
    }
    // hard_link publishes atomically and fails instead of replacing a valid key.
    let published = match std::fs::hard_link(&temporary, path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            Vault::read(path).map(drop)
        }
        Err(error) => Err(error.into()),
    };
    let directory = std::fs::File::open(path.parent().context("key directory missing")?)?;
    directory.sync_all()?;
    std::fs::remove_file(temporary)?;
    directory.sync_all()?;
    published
}
fn prepare_key(path: &Path, owner: Option<u32>) -> Result<()> {
    let mut key = [0; 32];
    SystemRandom::new()
        .fill(&mut key)
        .map_err(|_| anyhow::anyhow!("key generation failed"))?;
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o400)
        .open(path)?;
    file.write_all(&key)?;
    key.fill(0);
    std::os::unix::fs::chown(path, owner, owner)?;
    file.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{Vault, create_key, password};
    #[test]
    fn encryption_is_random_authenticated_and_bound_to_organization_and_connection()
    -> anyhow::Result<()> {
        let vault = Vault::new(&[7; 32])?;
        let secret = "postgresql://reader:private@db/data";
        let sealed = vault.seal("org", 1, secret)?;
        assert_ne!(sealed, vault.seal("org", 1, secret)?);
        assert!(!sealed.windows(7).any(|bytes| bytes == b"private"));
        assert_eq!(vault.open("org", 1, &sealed)?, secret);
        assert!(vault.open("other", 1, &sealed).is_err());
        assert!(vault.open("org", 2, &sealed).is_err());
        assert!(Vault::new(&[8; 32])?.open("org", 1, &sealed).is_err());
        for index in 0..sealed.len() {
            let mut damaged = sealed.clone();
            damaged[index] ^= 1;
            assert!(vault.open("org", 1, &damaged).is_err());
        }
        assert!(vault.open("org", 1, &[]).is_err());
        assert!(Vault::new(&[7; 31]).is_err());
        Ok(())
    }
    #[test]
    fn key_files_must_be_private_and_complete() -> anyhow::Result<()> {
        use std::{
            io::Write as _,
            os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
        };
        let mut suffix = [0; 12];
        ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut suffix)
            .map_err(|_| anyhow::anyhow!("test randomness unavailable"))?;
        let path = std::env::temp_dir().join(format!("pgderive-vault-{suffix:x?}"));
        assert!(Vault::read(&path).is_err());
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        file.write_all(&[7; 31])?;
        assert!(Vault::read(&path).is_err());
        file.write_all(&[7])?;
        assert!(Vault::read(&path).is_ok());
        file.set_permissions(std::fs::Permissions::from_mode(0o644))?;
        assert!(Vault::read(&path).is_err());
        std::fs::remove_file(path)?;
        Ok(())
    }
    #[test]
    fn local_key_publication_is_private_and_never_replaces_existing_key() -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt as _;
        let mut random = [0; 16];
        ring::rand::SecureRandom::fill(&ring::rand::SystemRandom::new(), &mut random)
            .map_err(|_| anyhow::anyhow!("test randomness unavailable"))?;
        let directory =
            std::env::temp_dir().join(format!("pgderive-key-{:x}", u128::from_be_bytes(random)));
        std::fs::create_dir(&directory)?;
        let path = directory.join("connection.key");
        // A leftover unpublished file from interrupted initialization is ignored.
        std::fs::write(directory.join("interrupted.pending"), [])?;
        create_key(&path, None)?;
        let original = std::fs::read(&path)?;
        assert_eq!(original.len(), 32);
        assert_eq!(
            std::fs::metadata(&path)?.permissions().mode() & 0o777,
            0o400
        );
        create_key(&path, None)?;
        assert_eq!(std::fs::read(&path)?, original);
        std::fs::remove_file(&path)?;
        std::fs::write(&path, [])?;
        assert!(create_key(&path, None).is_err());
        assert!(std::fs::read(&path)?.is_empty());
        std::fs::remove_dir_all(directory)?;
        Ok(())
    }
    #[test]
    fn password_change_cannot_change_endpoint_or_url_options() -> anyhow::Result<()> {
        let original = "postgresql://reader:old@db:5433/data?sslmode=verify-full";
        let rotated = password(original, "@:/?#% secret")?;
        let pg = crate::execution::settings(&rotated)?;
        assert_eq!(
            pg.endpoint(),
            crate::execution::settings(original)?.endpoint()
        );
        assert_eq!(serde_json::to_value(pg)?["password"], "@:/?#% secret");
        Ok(())
    }
}
