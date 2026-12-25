use crate::{causes, serve, wait, Caller, Failure};
use async_trait::async_trait;
use rmcp::transport::{
    auth::{AuthError, AuthorizationManager, AuthorizationRequest, CredentialRefreshGuard, CredentialStore, OAuthState, StoredCredentials},
    streamable_http_client::StreamableHttpClientTransportConfig,
    StreamableHttpClientTransport,
};
use serde_json::{Map, Value};
use std::{
    fs, io,
    path::{Path, PathBuf},
};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::TcpListener};

const PAGE: &str = "<!doctype html><meta charset=utf-8><title>OX</title><body style=\"font:16px system-ui;margin:4em\">OX has the answer. You can close this page.";

struct Kept {
    file: PathBuf,
    key: String,
}

fn key(name: &str, url: &str) -> String {
    format!("{name} {url}")
}

fn read(file: &Path) -> Map<String, Value> {
    fs::read(file).ok().and_then(|bytes| serde_json::from_slice(&bytes).ok()).unwrap_or_default()
}

fn write(file: &Path, all: &Map<String, Value>) -> io::Result<()> {
    let folder = file.parent().unwrap_or(Path::new("."));
    let mut making = fs::DirBuilder::new();
    let mut opening = fs::OpenOptions::new();
    making.recursive(true);
    opening.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
        making.mode(0o700);
        opening.mode(0o600);
    }
    making.create(folder)?;
    let next = file.with_extension(format!("{}.new", std::process::id()));
    io::Write::write_all(&mut opening.open(&next)?, &serde_json::to_vec_pretty(all)?)?;
    fs::rename(&next, file)
}

fn trouble(error: impl std::fmt::Display) -> AuthError {
    AuthError::CredentialStoreError(error.to_string())
}

#[async_trait]
impl CredentialStore for Kept {
    async fn load(&self) -> Result<Option<StoredCredentials>, AuthError> {
        read(&self.file).remove(&self.key).map(serde_json::from_value).transpose().map_err(trouble)
    }

    async fn save(&self, credentials: StoredCredentials) -> Result<(), AuthError> {
        let mut all = read(&self.file);
        all.insert(self.key.clone(), serde_json::to_value(credentials).map_err(trouble)?);
        write(&self.file, &all).map_err(trouble)
    }

    async fn clear(&self) -> Result<(), AuthError> {
        let mut all = read(&self.file);
        all.remove(&self.key);
        write(&self.file, &all).map_err(trouble)
    }

    async fn acquire_refresh_guard(&self) -> Result<Option<CredentialRefreshGuard>, AuthError> {
        let path = self.file.with_extension("lock");
        let lock = tokio::task::spawn_blocking(move || {
            let lock = fs::OpenOptions::new().write(true).create(true).truncate(false).open(path)?;
            lock.lock()?;
            io::Result::Ok(lock)
        }).await.map_err(trouble)?.map_err(trouble)?;
        Ok(Some(CredentialRefreshGuard::new(lock)))
    }
}

pub(crate) async fn stored(name: &str, url: &str, file: &Path) -> Option<AuthorizationManager> {
    let kept = Kept { file: file.to_owned(), key: key(name, url) };
    if !read(file).contains_key(&kept.key) {
        return None;
    }
    let mut manager = AuthorizationManager::new(url).await.ok()?;
    manager.set_credential_store(kept);
    manager.initialize_from_store().await.ok()?.then_some(manager)
}

pub fn forget(name: &str, url: &str, file: &Path) -> Result<bool, String> {
    let mut all = read(file);
    let known = all.remove(&key(name, url)).is_some();
    if known {
        write(file, &all).map_err(|error| format!("{} cannot be written: {error}", file.display()))?;
    }
    Ok(known)
}

pub fn sign_in(name: &str, url: &str, file: &Path, show: impl Fn(&str), pasted: impl FnOnce() -> Option<String> + Send + 'static, caller: Caller<'_>) -> Result<(), Failure> {
    let lost = |error: AuthError| Failure::Lost(causes(&error));
    wait(caller, async {
        let challenge = match serve(StreamableHttpClientTransport::from_config(StreamableHttpClientTransportConfig::with_uri(url)), caller.version).await {
            Ok(service) => {
                let _ = service.cancel().await;
                return Err(Failure::Said("it needs no sign-in".into()));
            }
            Err(error) => error.auth_challenge().map(str::to_owned),
        };
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.map_err(|error| Failure::Lost(error.to_string()))?;
        let here = format!("http://127.0.0.1:{}/callback", listener.local_addr().map_err(|error| Failure::Lost(error.to_string()))?.port());
        let mut manager = AuthorizationManager::new(url).await.map_err(lost)?;
        manager.set_credential_store(Kept { file: file.to_owned(), key: key(name, url) });
        let mut state = OAuthState::Unauthorized(manager);
        let mut request = AuthorizationRequest::new(&here).with_client_name("OX");
        if let Some(challenge) = challenge {
            request = request.with_challenge(challenge);
        }
        state.start_authorization(request).await.map_err(lost)?;
        let address = state.get_authorization_url().await.map_err(lost)?;
        if !address.starts_with("https://") && !address.starts_with("http://") {
            return Err(Failure::Said(format!("the sign-in address it gives is not a web address: {address}")));
        }
        show(&address);
        let answer = tokio::select! {
            query = answered(&listener) => format!("{here}?{}", query.map_err(|error| Failure::Lost(error.to_string()))?),
            Ok(Some(pasted)) = tokio::task::spawn_blocking(pasted) => pasted,
        };
        if let Some(refusal) = refusal(&answer) {
            return Err(Failure::Said(refusal));
        }
        state.handle_callback_url(&answer).await.map_err(lost)
    })
}

fn refusal(answer: &str) -> Option<String> {
    let answer = reqwest::Url::parse(answer).ok()?;
    let said = |name: &str| answer.query_pairs().find(|(key, _)| key == name).map(|(_, value)| value.into_owned());
    said("error").map(|error| said("error_description").unwrap_or(error))
}

async fn answered(listener: &TcpListener) -> io::Result<String> {
    loop {
        let (mut stream, _) = listener.accept().await?;
        let mut asked = Vec::new();
        while !asked.windows(4).any(|end| end == b"\r\n\r\n") && asked.len() < 65_536 {
            let read = stream.read_buf(&mut asked).await?;
            if read == 0 {
                break;
            }
        }
        let asked = String::from_utf8_lossy(&asked);
        let query = asked.split_whitespace().nth(1).and_then(|path| path.strip_prefix("/callback?")).map(str::to_owned);
        let (status, page) = if query.is_some() { ("200 OK", PAGE) } else { ("404 Not Found", "") };
        let _ = stream.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{page}", page.len()).as_bytes()).await;
        let _ = stream.shutdown().await;
        if let Some(query) = query {
            return Ok(query);
        }
    }
}
