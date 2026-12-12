use std::future::Future;

fn is_gnome() -> bool {
    if let Ok(de) = std::env::var("XDG_CURRENT_DESKTOP") {
        de.to_lowercase().contains("gnome")
    } else {
        false
    }
}

fn is_wayland() -> bool {
    std::env::var("WAYLAND_DISPLAY").is_ok()
        && std::env::var("XDG_SESSION_TYPE")
            .unwrap_or("".into())
            .to_lowercase()
            .contains("wayland")
}

pub async fn load_watcher<T, F, Fut>(loader: F) -> anyhow::Result<T>
where
    F: Fn() -> Fut,
    Fut: Future<Output = anyhow::Result<T>>,
{
    if is_gnome() && is_wayland() {
        debug!("Gnome Wayland detected");
        for _ in 0..2 {
            match loader().await {
                Ok(watcher) => return Ok(watcher),
                Err(e) => debug!("Failed to load Gnome Wayland watcher: {e}"),
            }
            tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;
        }
        loader().await
    } else {
        loader().await
    }
}
