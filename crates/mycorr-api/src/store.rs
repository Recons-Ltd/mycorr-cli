//! Who is logged in where, and the secrets that go with it.
//!
//! `profiles.json` never holds a token. Secrets live behind [`SecretBackend`].

use std::collections::BTreeMap;
use std::fmt;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::error::{ApiError, ErrorClass};
use crate::oauth::Tokens;

/// A token this close to its end is replaced before it is used.
const REFRESH_MARGIN_SECS: i64 = 60;

/// One login: a person in one org on one host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Profile {
    pub host: String,
    /// The OAuth client this login belongs to. Each login has its own, because
    /// the server ends a client's earlier logins at each new one.
    #[serde(default)]
    pub client_id: String,
    /// `None` for an account with no org.
    pub org_id: Option<String>,
    pub org_name: Option<String>,
    pub email: Option<String>,
    pub scope: String,
    /// Unix seconds. `None` once the login is over.
    pub expires_at: Option<i64>,
}

impl Profile {
    /// What the store files it under.
    #[must_use]
    pub fn key(&self) -> String {
        match &self.org_id {
            Some(org) => format!("{}/{org}", self.host),
            None => self.host.clone(),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Secret {
    pub access_token: String,
    pub refresh_token: String,
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(..)")
    }
}

/// A login the store let go of, for the caller to end on the server.
#[derive(Debug, PartialEq, Eq)]
pub struct Released {
    pub profile: Profile,
    pub secret: Option<Secret>,
}

/// Where secrets are kept.
pub trait SecretBackend: Send + Sync {
    /// # Errors
    /// When the storage cannot be read. A missing secret is `None`.
    fn get(&self, key: &str) -> Result<Option<Secret>, ApiError>;
    /// # Errors
    /// When the secret could not be saved.
    fn set(&self, key: &str, secret: &Secret) -> Result<(), ApiError>;
    /// Deleting a missing secret succeeds.
    ///
    /// # Errors
    /// When the secret may still be there.
    fn delete(&self, key: &str) -> Result<(), ApiError>;
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Profiles {
    #[serde(default)]
    default: Option<String>,
    #[serde(default)]
    profiles: BTreeMap<String, Profile>,
}

/// Secrets in a file only its owner can read.
pub struct FileBackend {
    file: JsonFile,
}

pub struct ProfileStore {
    dir: PathBuf,
    file: JsonFile,
    secrets: Box<dyn SecretBackend>,
}

/// A JSON file that is replaced whole, by one writer at a time.
struct JsonFile {
    path: PathBuf,
}

impl JsonFile {
    fn read<T: DeserializeOwned + Default>(&self) -> Result<T, ApiError> {
        let text = match fs::read(&self.path) {
            Ok(text) => text,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(T::default()),
            Err(e) => return Err(storage(&self.path, &e)),
        };
        // Treating a damaged file as empty would log everyone out for good.
        serde_json::from_slice(&text).map_err(|e| storage(&self.path, &e))
    }

    fn update<T, R>(&self, change: impl FnOnce(&mut T) -> R) -> Result<R, ApiError>
    where
        T: DeserializeOwned + Serialize + Default,
    {
        let _lock = lock(&self.path.with_extension("lock"))?;
        let mut value = self.read()?;
        let result = change(&mut value);
        self.replace(&value).map_err(|e| storage(&self.path, &e))?;
        Ok(result)
    }

    fn replace(&self, value: &impl Serialize) -> io::Result<()> {
        // `tempfile` creates it readable by its owner alone.
        let mut file = tempfile::NamedTempFile::new_in(parent(&self.path))?;
        serde_json::to_writer_pretty(&mut file, value)?;
        file.flush()?;
        // A refresh token works once, so losing the new one ends the login.
        file.as_file().sync_all()?;
        // Windows refuses while another process has the old file open.
        for _ in 0..20 {
            match file.persist(&self.path) {
                Err(e) if e.error.kind() == io::ErrorKind::PermissionDenied => file = e.file,
                done => return done.map(drop).map_err(Into::into),
            }
            thread::sleep(Duration::from_millis(50));
        }
        file.persist(&self.path)?;
        Ok(())
    }
}

impl FileBackend {
    #[must_use]
    pub fn new(dir: &Path) -> Self {
        Self {
            file: JsonFile {
                path: dir.join("credentials.json"),
            },
        }
    }
}

impl SecretBackend for FileBackend {
    fn get(&self, key: &str) -> Result<Option<Secret>, ApiError> {
        let mut all: BTreeMap<String, Secret> = self.file.read()?;
        Ok(all.remove(key))
    }

    fn set(&self, key: &str, secret: &Secret) -> Result<(), ApiError> {
        self.file.update(|all: &mut BTreeMap<String, Secret>| {
            all.insert(key.to_owned(), secret.clone());
        })
    }

    fn delete(&self, key: &str) -> Result<(), ApiError> {
        self.file.update(|all: &mut BTreeMap<String, Secret>| {
            all.remove(key);
        })
    }
}

/// The system keychain, or a private file where there is none or `use_file` asks.
///
/// `is_custom_dir` keeps the logins of a directory the person chose apart from
/// the usual ones, which the keychain would otherwise mix up.
#[must_use]
pub fn default_backend(dir: &Path, is_custom_dir: bool, use_file: bool) -> Box<dyn SecretBackend> {
    #[cfg(any(target_os = "macos", target_os = "windows"))]
    if !use_file {
        return Box::new(keychain::Keychain {
            service: if is_custom_dir {
                let dir = std::path::absolute(dir).unwrap_or_else(|_| dir.to_owned());
                format!("mycorr-cli {}", dir.display())
            } else {
                "mycorr-cli".into()
            },
        });
    }
    let _ = (use_file, is_custom_dir);
    Box::new(FileBackend::new(dir))
}

#[cfg(any(target_os = "macos", target_os = "windows"))]
mod keychain {
    use std::sync::LazyLock;

    use keyring_core::{Entry, Error};

    use super::{ApiError, ErrorClass, Secret, SecretBackend};

    static SYSTEM_STORE: LazyLock<keyring_core::Result<()>> = LazyLock::new(|| {
        #[cfg(target_os = "macos")]
        let store = apple_native_keyring_store::keychain::Store::new()?;
        #[cfg(target_os = "windows")]
        let store = windows_native_keyring_store::Store::new()?;
        keyring_core::set_default_store(store);
        Ok(())
    });

    pub struct Keychain {
        pub service: String,
    }

    impl Keychain {
        fn entry(&self, key: &str) -> Result<Entry, ApiError> {
            SYSTEM_STORE.as_ref().map_err(|e| failed(e))?;
            Entry::new(&self.service, key).map_err(|e| failed(&e))
        }
    }

    impl SecretBackend for Keychain {
        fn get(&self, key: &str) -> Result<Option<Secret>, ApiError> {
            match self.entry(key)?.get_secret() {
                Ok(bytes) => serde_json::from_slice(&bytes)
                    .map(Some)
                    .map_err(|_| failed(&"the saved login is damaged")),
                Err(Error::NoEntry) => Ok(None),
                Err(e) => Err(failed(&e)),
            }
        }

        fn set(&self, key: &str, secret: &Secret) -> Result<(), ApiError> {
            let bytes = serde_json::to_vec(secret).map_err(|e| failed(&e))?;
            self.entry(key)?.set_secret(&bytes).map_err(|e| failed(&e))
        }

        fn delete(&self, key: &str) -> Result<(), ApiError> {
            match self.entry(key)?.delete_credential() {
                Ok(()) | Err(Error::NoEntry) => Ok(()),
                Err(e) => Err(failed(&e)),
            }
        }
    }

    fn failed(e: &dyn std::fmt::Display) -> ApiError {
        ApiError {
            status: None,
            code: "keychain_failed".into(),
            message: format!("the system keychain could not be used: {e}"),
            hint: Some(
                "set MYCORR_CREDENTIALS=file to keep logins in a private file instead".into(),
            ),
            class: ErrorClass::Other,
        }
    }
}

impl ProfileStore {
    /// # Errors
    /// When the directory cannot be created.
    pub fn open(dir: &Path, secrets: Box<dyn SecretBackend>) -> Result<Self, ApiError> {
        create_private_dir(dir).map_err(|e| storage(dir, &e))?;
        Ok(Self {
            dir: dir.to_owned(),
            file: JsonFile {
                path: dir.join("profiles.json"),
            },
            secrets,
        })
    }

    /// Saves a login under its key and returns the one it replaced, if any.
    /// The first login becomes the default.
    ///
    /// # Errors
    /// When the login could not be saved.
    pub fn save(&self, profile: &Profile, secret: &Secret) -> Result<Option<Released>, ApiError> {
        let key = profile.key();
        // A refresh in progress would otherwise overwrite or end this login.
        let _lock = self.lock_refresh()?;
        let old = self.get(&key)?;
        // An unreadable old secret must not stop a new login.
        let old_secret = self.secrets.get(&key).ok().flatten();
        self.secrets.set(&key, secret)?;
        self.file.update(|p: &mut Profiles| {
            p.default.get_or_insert_with(|| key.clone());
            p.profiles.insert(key.clone(), profile.clone());
        })?;
        Ok(old.map(|profile| Released {
            profile,
            secret: old_secret,
        }))
    }

    /// # Errors
    /// When the store cannot be read.
    pub fn get(&self, key: &str) -> Result<Option<Profile>, ApiError> {
        Ok(self.list()?.remove(key))
    }

    /// # Errors
    /// When the store cannot be read.
    pub fn secret(&self, key: &str) -> Result<Option<Secret>, ApiError> {
        self.secrets.get(key)
    }

    /// # Errors
    /// When the store cannot be read.
    pub fn list(&self) -> Result<BTreeMap<String, Profile>, ApiError> {
        Ok(self.file.read::<Profiles>()?.profiles)
    }

    /// # Errors
    /// When the store cannot be read.
    pub fn default_key(&self) -> Result<Option<String>, ApiError> {
        Ok(self.file.read::<Profiles>()?.default)
    }

    /// # Errors
    /// When the store cannot be written.
    pub fn set_default(&self, key: &str) -> Result<(), ApiError> {
        self.file
            .update(|p: &mut Profiles| p.default = Some(key.to_owned()))
    }

    /// Forgets a login and returns it. A single remaining one becomes the default.
    ///
    /// # Errors
    /// When the secret may still be there, and then the profile is kept too.
    pub fn remove(&self, key: &str) -> Result<Option<Released>, ApiError> {
        // A refresh in progress would otherwise write its new secret afterwards.
        let _lock = self.lock_refresh()?;
        let secret = self.secrets.get(key)?;
        self.secrets.delete(key)?;
        self.file.update(|p: &mut Profiles| {
            let profile = p.profiles.remove(key)?;
            if p.default.as_deref() == Some(key) {
                p.default = match p.profiles.len() {
                    1 => p.profiles.keys().next().cloned(),
                    _ => None,
                };
            }
            Some(Released { profile, secret })
        })
    }

    fn lock_refresh(&self) -> Result<File, ApiError> {
        lock(&self.dir.join("refresh.lock"))
    }

    /// Ends a login the server no longer honours, but still lists it.
    fn end(&self, key: &str) -> Result<(), ApiError> {
        self.secrets.delete(key)?;
        self.set_expiry(key, None)
    }

    fn set_expiry(&self, key: &str, expires_at: Option<i64>) -> Result<(), ApiError> {
        self.file.update(|p: &mut Profiles| {
            if let Some(profile) = p.profiles.get_mut(key) {
                profile.expires_at = expires_at;
            }
        })
    }
}

/// Picks a login: the flag, then the environment, then the default.
///
/// An org is named by its id, its exact name or the login's key.
///
/// # Errors
/// When nothing matches, or a name matches more than one login.
pub fn resolve(
    store: &ProfileStore,
    flag: Option<&str>,
    env: Option<&str>,
) -> Result<String, ApiError> {
    let profiles = store.list()?;
    let Some(wanted) = flag.or(env).filter(|w| !w.is_empty()) else {
        return match store.default_key()? {
            Some(key) if profiles.contains_key(&key) => Ok(key),
            _ if profiles.is_empty() => Err(signed_out("not_logged_in", "you are not logged in")),
            _ => Err(usage(
                "no_default_org",
                "no org is selected".into(),
                "pick one with `mycorr auth switch`",
            )),
        };
    };
    let matches: Vec<_> = profiles
        .iter()
        .filter(|(key, p)| {
            [Some(*key), p.org_id.as_ref(), p.org_name.as_ref()].contains(&Some(&wanted.to_owned()))
        })
        .map(|(key, _)| key.clone())
        .collect();
    match matches.as_slice() {
        [key] => Ok(key.clone()),
        [] => Err(usage(
            "unknown_org",
            format!("you are not logged in to `{wanted}`"),
            "see your logins with `mycorr auth status`",
        )),
        several => Err(usage(
            "ambiguous_org",
            format!("`{wanted}` matches several logins: {}", several.join(", ")),
            "use the full key instead of the name",
        )),
    }
}

/// An access token with at least a minute left, refreshed first when needed.
///
/// Commands run side by side share one refresh: the server accepts each
/// refresh token once, so a second try would end the login. `refresh` is given
/// the login and its refresh token.
///
/// # Errors
/// When the login is over, or the refresh failed for now. Only the server
/// saying the login is over drops it.
pub fn fresh_token(
    store: &ProfileStore,
    key: &str,
    refresh: impl Fn(&Profile, &str) -> Result<Tokens, ApiError>,
) -> Result<String, ApiError> {
    if let Some(token) = usable(store, key)? {
        return Ok(token);
    }
    let _lock = store.lock_refresh()?;
    // Another command may have refreshed while this one waited.
    if let Some(token) = usable(store, key)? {
        return Ok(token);
    }
    let over = || signed_out("session_expired", "your login has expired");
    let profile = store.get(key)?.ok_or_else(over)?;
    let secret = store.secret(key)?.ok_or_else(over)?;
    match refresh(&profile, &secret.refresh_token) {
        Ok(tokens) => {
            let expires_at = now().saturating_add(tokens.expires_in);
            // The secret first: a reader that sees the new expiry must find it.
            store.secrets.set(key, &Secret::from(&tokens))?;
            store.set_expiry(key, Some(expires_at))?;
            Ok(tokens.access_token)
        }
        Err(e) if matches!(e.code.as_str(), "invalid_grant" | "invalid_client") => {
            store.end(key)?;
            Err(over())
        }
        Err(e) => Err(e),
    }
}

/// The stored token when it still has time left.
fn usable(store: &ProfileStore, key: &str) -> Result<Option<String>, ApiError> {
    let expires_at = store.get(key)?.and_then(|p| p.expires_at);
    if expires_at.is_none_or(|t| t.saturating_sub(now()) < REFRESH_MARGIN_SECS) {
        return Ok(None);
    }
    Ok(store.secret(key)?.map(|s| s.access_token))
}

impl From<&Tokens> for Secret {
    fn from(tokens: &Tokens) -> Self {
        Self {
            access_token: tokens.access_token.clone(),
            refresh_token: tokens.refresh_token.clone(),
        }
    }
}

/// Unix seconds.
#[must_use]
pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_secs()).ok())
        .unwrap_or_default()
}

/// Waits for the lock. The system releases it when its process ends.
fn lock(path: &Path) -> Result<File, ApiError> {
    let open = || {
        let file = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path)?;
        file.lock()?;
        Ok(file)
    };
    open().map_err(|e: io::Error| storage(path, &e))
}

fn create_private_dir(dir: &Path) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir)
}

fn parent(path: &Path) -> &Path {
    path.parent().unwrap_or(Path::new("."))
}

fn storage(path: &Path, e: &dyn fmt::Display) -> ApiError {
    ApiError {
        status: None,
        code: "storage_failed".into(),
        message: format!("could not use {}: {e}", path.display()),
        hint: None,
        class: ErrorClass::Other,
    }
}

fn signed_out(code: &str, message: &str) -> ApiError {
    ApiError {
        status: None,
        code: code.into(),
        message: message.into(),
        hint: Some("log in with `mycorr auth login`".into()),
        class: ErrorClass::Auth,
    }
}

fn usage(code: &str, message: String, hint: &str) -> ApiError {
    ApiError {
        status: None,
        code: code.into(),
        message,
        hint: Some(hint.into()),
        class: ErrorClass::Usage,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;
    use std::time::Duration;

    use super::*;

    const HOST: &str = "https://m.test";

    fn open(dir: &Path) -> ProfileStore {
        ProfileStore::open(dir, Box::new(FileBackend::new(dir))).unwrap()
    }

    fn profile(org: &str, name: &str, expires_in: i64) -> Profile {
        Profile {
            host: HOST.into(),
            client_id: format!("client-{org}"),
            org_id: Some(org.into()),
            org_name: Some(name.into()),
            email: Some("ada@example.com".into()),
            scope: "read".into(),
            expires_at: Some(now() + expires_in),
        }
    }

    fn secret(n: &str) -> Secret {
        Secret {
            access_token: format!("access-{n}"),
            refresh_token: format!("refresh-{n}"),
        }
    }

    fn tokens(n: &str) -> Tokens {
        Tokens {
            access_token: format!("access-{n}"),
            refresh_token: format!("refresh-{n}"),
            expires_in: 3600,
            scope: "mcp:access".into(),
        }
    }

    fn refused(code: &str, class: ErrorClass) -> ApiError {
        ApiError {
            status: Some(400),
            code: code.into(),
            message: String::new(),
            hint: None,
            class,
        }
    }

    fn save(store: &ProfileStore, p: &Profile, s: &Secret) -> String {
        store.save(p, s).unwrap();
        p.key()
    }

    /// A store with one login whose token needs a refresh.
    fn stale() -> (tempfile::TempDir, ProfileStore, String) {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        let key = save(&store, &profile("org-1", "Acme", 30), &secret("old"));
        (dir, store, key)
    }

    #[test]
    fn a_saved_login_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let (p, s) = (profile("org-1", "Acme", 3600), secret("1"));
        let key = save(&open(dir.path()), &p, &s);
        let again = open(dir.path());
        assert_eq!(again.get(&key).unwrap(), Some(p));
        assert_eq!(again.secret(&key).unwrap(), Some(s));
        assert_eq!(again.default_key().unwrap(), Some(key));
    }

    #[test]
    fn profiles_json_holds_no_token() {
        let (dir, _store, _) = stale();
        let text = fs::read_to_string(dir.path().join("profiles.json")).unwrap();
        assert!(text.contains("Acme"));
        assert!(
            !text.contains("access-") && !text.contains("refresh-"),
            "{text}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn the_files_and_their_directory_are_private() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("mycorr");
        save(&open(&config), &profile("org-1", "Acme", 1), &secret("1"));
        let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&config), 0o700);
        assert_eq!(mode(&config.join("credentials.json")), 0o600);
        assert_eq!(mode(&config.join("profiles.json")), 0o600);
    }

    #[test]
    fn a_damaged_file_is_reported_and_left_alone() {
        let (dir, store, _) = stale();
        let path = dir.path().join("profiles.json");
        fs::write(&path, "{ half").unwrap();
        assert_eq!(store.list().unwrap_err().code, "storage_failed");
        assert_eq!(store.set_default("k").unwrap_err().code, "storage_failed");
        assert_eq!(fs::read_to_string(&path).unwrap(), "{ half");
    }

    #[test]
    fn removing_the_default_falls_back_only_to_a_single_login() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        let keys = ["1", "2", "3"].map(|n| save(&store, &profile(n, n, 1), &secret(n)));
        store.remove(&keys[0]).unwrap();
        assert_eq!(store.default_key().unwrap(), None);
        assert_eq!(
            resolve(&store, None, None).unwrap_err().code,
            "no_default_org"
        );
        store.set_default(&keys[1]).unwrap();
        store.remove(&keys[1]).unwrap();
        assert_eq!(store.default_key().unwrap().as_ref(), Some(&keys[2]));
        assert_eq!(store.secret(&keys[1]).unwrap(), None);
    }

    #[test]
    fn resolve_prefers_the_flag_then_the_env_then_the_default() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        assert_eq!(
            resolve(&store, None, None).unwrap_err().code,
            "not_logged_in"
        );
        let [a, b, c] = ["a", "b", "c"].map(|n| save(&store, &profile(n, n, 1), &secret(n)));
        assert_eq!(resolve(&store, Some("c"), Some("b")).unwrap(), c);
        assert_eq!(resolve(&store, None, Some("b")).unwrap(), b);
        assert_eq!(resolve(&store, None, None).unwrap(), a);
    }

    #[test]
    fn an_org_is_found_by_id_exact_name_or_key() {
        let (_dir, store, key) = stale();
        for wanted in ["org-1", "Acme", &key] {
            assert_eq!(
                resolve(&store, Some(wanted), None).unwrap(),
                key,
                "{wanted}"
            );
        }
        assert_eq!(
            resolve(&store, Some("acm"), None).unwrap_err().code,
            "unknown_org"
        );
        save(&store, &profile("org-2", "Acme", 1), &secret("2"));
        let e = resolve(&store, Some("Acme"), None).unwrap_err();
        assert_eq!(
            (e.class, e.code.as_str()),
            (ErrorClass::Usage, "ambiguous_org")
        );
    }

    #[test]
    fn a_token_far_from_expiry_is_returned_as_is() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        let key = save(&store, &profile("org-1", "Acme", 3600), &secret("1"));
        let token = fresh_token(&store, &key, |_, _| panic!("no refresh is due")).unwrap();
        assert_eq!(token, "access-1");
    }

    #[test]
    fn a_stale_token_is_refreshed_and_the_new_one_saved() {
        let (_dir, store, key) = stale();
        let token = fresh_token(&store, &key, |login, old| {
            assert_eq!(login.client_id, "client-org-1");
            assert_eq!(old, "refresh-old");
            Ok(tokens("new"))
        });
        assert_eq!(token.unwrap(), "access-new");
        assert_eq!(store.secret(&key).unwrap(), Some(secret("new")));
        assert!(store.get(&key).unwrap().unwrap().expires_at.unwrap() > now() + 3000);
    }

    #[test]
    fn eight_commands_at_once_refresh_exactly_once() {
        let (dir, _store, key) = stale();
        let (refreshes, start) = (AtomicUsize::new(0), Barrier::new(8));
        thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    // Its own store, as another process would have.
                    let store = open(dir.path());
                    start.wait();
                    let token = fresh_token(&store, &key, |_, _| {
                        refreshes.fetch_add(1, Ordering::SeqCst);
                        thread::sleep(Duration::from_millis(100));
                        Ok(tokens("new"))
                    });
                    assert_eq!(token.unwrap(), "access-new");
                });
            }
        });
        assert_eq!(refreshes.load(Ordering::SeqCst), 1);
    }

    /// Runs `other` while a refresh is waiting for the server.
    fn during_refresh(
        answer: Result<Tokens, ApiError>,
        other: impl Fn(&ProfileStore, &str) + Sync,
    ) -> (ProfileStore, String) {
        let (dir, store, key) = stale();
        let started = Barrier::new(2);
        thread::scope(|scope| {
            scope.spawn(|| {
                let _ = fresh_token(&store, &key, |_, _| {
                    started.wait();
                    thread::sleep(Duration::from_millis(200));
                    answer.clone()
                });
            });
            started.wait();
            other(&open(dir.path()), &key);
        });
        // The files are gone after this, so read them into a store that stays.
        let kept = tempfile::tempdir().unwrap().keep();
        for file in ["profiles.json", "credentials.json"] {
            fs::copy(dir.path().join(file), kept.join(file)).unwrap();
        }
        (open(&kept), key)
    }

    #[test]
    fn a_login_during_a_refresh_is_not_undone_by_it() {
        let (store, key) = during_refresh(
            Err(refused("invalid_grant", ErrorClass::Auth)),
            |store, _| {
                save(store, &profile("org-1", "Acme", 3600), &secret("newest"));
            },
        );
        assert_eq!(store.secret(&key).unwrap(), Some(secret("newest")));
        assert!(store.get(&key).unwrap().unwrap().expires_at.is_some());
    }

    #[test]
    fn a_logout_during_a_refresh_releases_the_new_secret_and_leaves_none() {
        let (store, key) = during_refresh(Ok(tokens("new")), |store, key| {
            let released = store.remove(key).unwrap().unwrap();
            assert_eq!(released.secret, Some(secret("new")));
        });
        assert_eq!(store.secret(&key).unwrap(), None);
        assert_eq!(store.get(&key).unwrap(), None);
    }

    #[test]
    fn saving_over_a_login_releases_the_old_one() {
        let (_dir, store, _) = stale();
        let released = store
            .save(&profile("org-1", "Acme", 3600), &secret("new"))
            .unwrap()
            .unwrap();
        assert_eq!(released.secret, Some(secret("old")));
    }

    #[test]
    fn logins_saved_at_once_are_all_kept() {
        let dir = tempfile::tempdir().unwrap();
        thread::scope(|scope| {
            for n in 0..8 {
                let store = open(dir.path());
                scope.spawn(move || {
                    let n = n.to_string();
                    save(&store, &profile(&n, &n, 1), &secret(&n));
                });
            }
        });
        let store = open(dir.path());
        let logins = store.list().unwrap();
        assert_eq!(logins.len(), 8);
        for key in logins.keys() {
            assert!(store.secret(key).unwrap().is_some(), "{key}");
        }
    }

    #[test]
    fn invalid_grant_drops_the_secret_and_says_session_expired() {
        let (_dir, store, key) = stale();
        let e = fresh_token(&store, &key, |_, _| {
            Err(refused("invalid_grant", ErrorClass::Auth))
        })
        .unwrap_err();
        assert_eq!(
            (e.class, e.code.as_str()),
            (ErrorClass::Auth, "session_expired")
        );
        assert_eq!(store.secret(&key).unwrap(), None);
        assert_eq!(store.get(&key).unwrap().unwrap().expires_at, None);
        let again = fresh_token(&store, &key, |_, _| panic!("nothing left to refresh"));
        assert_eq!(again.unwrap_err().code, "session_expired");
    }

    #[test]
    fn invalid_client_during_refresh_ends_the_login() {
        let (_dir, store, key) = stale();
        let e = fresh_token(&store, &key, |_, _| {
            Err(refused("invalid_client", ErrorClass::Auth))
        })
        .unwrap_err();
        assert_eq!(e.code, "session_expired");
        assert_eq!(store.secret(&key).unwrap(), None);
    }

    #[test]
    fn any_other_refresh_failure_keeps_the_login() {
        // A 400 server_error, a 500, no network, and a 401 that is not about the login.
        let failures = [
            ("server_error", ErrorClass::Retry),
            ("http_500", ErrorClass::Retry),
            ("network", ErrorClass::Retry),
            ("invalid_token", ErrorClass::Auth),
        ];
        for (code, class) in failures {
            let (_dir, store, key) = stale();
            let e = fresh_token(&store, &key, |_, _| Err(refused(code, class))).unwrap_err();
            assert_eq!((e.code.as_str(), e.class), (code, class));
            assert_eq!(store.secret(&key).unwrap(), Some(secret("old")), "{code}");
            assert!(
                store.get(&key).unwrap().unwrap().expires_at.is_some(),
                "{code}"
            );
        }
    }

    /// Uses the real keychain, so it runs only when asked: CI does on macOS and Windows.
    #[cfg(any(target_os = "macos", target_os = "windows"))]
    #[test]
    #[ignore = "writes to the system keychain"]
    fn the_keychain_keeps_and_forgets_a_secret() {
        let keychain = keychain::Keychain {
            service: "mycorr-cli-test".into(),
        };
        let key = format!("test-{}", std::process::id());
        // As long as a real login, which Windows has to accept.
        let long = Secret {
            access_token: "a".repeat(1200),
            refresh_token: "r".repeat(100),
        };
        assert_eq!(keychain.get(&key).unwrap(), None);
        for secret in [secret("1"), long] {
            keychain.set(&key, &secret).unwrap();
            assert_eq!(keychain.get(&key).unwrap(), Some(secret));
        }
        keychain.delete(&key).unwrap();
        keychain.delete(&key).unwrap();
        assert_eq!(keychain.get(&key).unwrap(), None);
    }

    #[test]
    fn asking_for_the_file_never_touches_the_keychain() {
        let dir = tempfile::tempdir().unwrap();
        default_backend(dir.path(), true, true)
            .set("k", &secret("1"))
            .unwrap();
        assert!(dir.path().join("credentials.json").exists());
    }

    #[test]
    fn debug_output_never_shows_a_secret() {
        assert_eq!(format!("{:?}", secret("1")), "Secret(..)");
    }
}
