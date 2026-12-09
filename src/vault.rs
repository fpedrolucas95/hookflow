//! AEAD envelope; the database contains no managed credential plaintext.
use anyhow::{anyhow, ensure, Result};
use ring::{
    aead,
    rand::{SecureRandom, SystemRandom},
};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::Path,
};
const AAD: &[u8] = b"hookflow-managed-settings-v1";

pub struct Vault(aead::LessSafeKey);
impl Vault {
    pub fn open(database: &Path, existing: bool) -> Result<Self> {
        let mut name = database.as_os_str().to_os_string();
        name.push(".vault-key");
        let path = std::path::PathBuf::from(name);
        let mut bytes = [0u8; 32];
        let mut file = match File::open(&path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && !existing => {
                SystemRandom::new()
                    .fill(&mut bytes)
                    .map_err(|_| anyhow!("random generator failed"))?;
                let mut file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&path)?;
                file.write_all(&bytes)?;
                file.sync_all()?;
                File::open(
                    path.parent()
                        .filter(|p| !p.as_os_str().is_empty())
                        .unwrap_or(Path::new(".")),
                )?
                .sync_all()?;
                File::open(&path)?
            }
            Err(e) => return Err(e.into()),
        };
        let metadata = file.metadata()?;
        ensure!(
            metadata.is_file()
                && metadata.len() == 32
                && metadata.permissions().mode() & 0o077 == 0,
            "vault key must be a private 32-byte file"
        );
        file.read_exact(&mut bytes)?;
        let key = aead::UnboundKey::new(&aead::AES_256_GCM, &bytes)
            .map_err(|_| anyhow!("invalid vault key"))?;
        Ok(Self(aead::LessSafeKey::new(key)))
    }
    pub fn seal(&self, plaintext: &[u8]) -> Result<String> {
        let mut nonce = [0u8; 12];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| anyhow!("random generator failed"))?;
        let mut ciphertext = plaintext.to_vec();
        self.0
            .seal_in_place_append_tag(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(AAD),
                &mut ciphertext,
            )
            .map_err(|_| anyhow!("vault encryption failed"))?;
        Ok(format!(
            "v1:{}:{}",
            hex::encode(nonce),
            hex::encode(ciphertext)
        ))
    }
    pub fn open_envelope(&self, envelope: &str) -> Result<Vec<u8>> {
        let mut parts = envelope.split(':');
        ensure!(parts.next() == Some("v1"), "unsupported vault envelope");
        let nonce = hex::decode(parts.next().ok_or_else(|| anyhow!("missing nonce"))?)?;
        let mut body = hex::decode(parts.next().ok_or_else(|| anyhow!("missing ciphertext"))?)?;
        ensure!(parts.next().is_none(), "invalid vault envelope");
        let nonce =
            aead::Nonce::try_assume_unique_for_key(&nonce).map_err(|_| anyhow!("invalid nonce"))?;
        let plaintext = self
            .0
            .open_in_place(nonce, aead::Aad::from(AAD), &mut body)
            .map_err(|_| anyhow!("vault authentication failed"))?;
        Ok(plaintext.to_vec())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn authenticated_envelope() {
        let key = aead::UnboundKey::new(&aead::AES_256_GCM, &[7; 32]).unwrap();
        let vault = Vault(aead::LessSafeKey::new(key));
        let a = vault.seal(b"secret").unwrap();
        assert_ne!(a, vault.seal(b"secret").unwrap());
        assert_eq!(vault.open_envelope(&a).unwrap(), b"secret");
        let mut tampered = a.into_bytes();
        let last = tampered.last_mut().unwrap();
        *last = if *last == b'0' { b'1' } else { b'0' };
        assert!(vault
            .open_envelope(std::str::from_utf8(&tampered).unwrap())
            .is_err());
    }
}
