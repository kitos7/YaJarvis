//! Общий интерфейс музыки. Поиск, аккаунт и декодирование принадлежат модулю-провайдеру.
use crate::{
    alice_music::AliceMusic,
    fastcmd,
    plugins::{Host, MusicProvider},
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

#[derive(Clone, Default, Deserialize, Serialize)]
#[serde(default)]
pub struct Remote {
    pub playing: bool,
    pub active: bool,
    pub paused: bool,
    pub proposal: bool,
    pub personal_search: bool,
    pub repeat: bool,
    pub cur: Value,
    pub pos: f64,
    pub status: String,
}

const LOCAL_RESUME_WINDOW: Duration = Duration::from_secs(300);
const RECENT_HISTORY_FILE: &str = "music-history.json";
const RECENT_HISTORY_MAX: usize = 60;
const UNIFIED_HISTORY_MAX: usize = 30;

#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
struct RecentEntry {
    source: String,
    source_name: String,
    track: Value,
    updated_ms: i64,
}

#[derive(Default)]
struct RecentLedger {
    loaded: bool,
    entries: Vec<RecentEntry>,
}

pub struct Music {
    state: Mutex<Remote>,
    paused_at: Mutex<Option<Instant>>,
    active_provider: Mutex<Option<String>>,
    data_dir: OnceLock<PathBuf>,
    provider_names: Mutex<HashMap<String, String>>,
    recent: Mutex<RecentLedger>,
    pub alice: Mutex<AliceMusic>,
    button: Mutex<Button>,
    cancel: tokio::sync::watch::Sender<u64>,
    playing_tx: tokio::sync::watch::Sender<bool>,
    active_tx: tokio::sync::watch::Sender<bool>,
}

#[derive(Default)]
struct Button {
    youtube_pause: bool,
    at: Option<Instant>,
}
impl Default for Music {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            paused_at: Mutex::default(),
            active_provider: Mutex::default(),
            data_dir: OnceLock::new(),
            provider_names: Mutex::default(),
            recent: Mutex::default(),
            alice: Mutex::default(),
            button: Mutex::default(),
            cancel: tokio::sync::watch::channel(0).0,
            playing_tx: tokio::sync::watch::channel(false).0,
            active_tx: tokio::sync::watch::channel(false).0,
        }
    }
}

fn is_unsupported_op(err: &str) -> bool {
    let lower = err.to_lowercase();
    [
        "неизвест",
        "не поддержив",
        "unknown",
        "unsupported",
        "not implemented",
    ]
    .iter()
    .any(|p| lower.contains(p))
}

fn normalize_source_token(s: &str) -> String {
    s.to_lowercase()
        .replace('ё', "е")
        .chars()
        .map(|c| if c.is_alphanumeric() { c } else { ' ' })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn matches_requested_source(p: &MusicProvider, requested: &str) -> bool {
    let raw = requested.trim();
    if raw.is_empty() {
        return false;
    }
    if p.id.eq_ignore_ascii_case(raw) || p.name.to_lowercase() == raw.to_lowercase() {
        return true;
    }
    let norm_req = normalize_source_token(raw);
    if norm_req.is_empty() {
        return false;
    }
    if p.id == "youtube"
        && matches!(
            norm_req.as_str(),
            "youtube" | "ютуб" | "ютьюб" | "yt" | "youtube music" | "ютуб музыка"
        )
    {
        return true;
    }
    if p.id == "yandex-music"
        && matches!(
            norm_req.as_str(),
            "яндекс" | "яндекс музыка" | "ямузыка" | "yandex" | "yandex music" | "yandex-music"
        )
    {
        return true;
    }
    let norm_id = normalize_source_token(&p.id);
    let norm_name = normalize_source_token(&p.name);
    let alias = if norm_req == "вк" { "vk" } else { norm_req.as_str() };
    norm_id == norm_req
        || norm_name == norm_req
        || (alias.len() >= 2 && (norm_id.contains(alias) || norm_name.contains(alias)))
}

fn provider_aliases(id_norm: &str, name_norm: &str) -> Vec<&'static str> {
    let mut out = Vec::new();
    if id_norm.contains("vk") || name_norm.contains("vk") || name_norm.contains("вк") {
        out.extend_from_slice(&["в вк", "на вк", "с вк", "из вк", "через вк", "вконтакте", "vk"]);
    }
    if id_norm.contains("soundcloud") || name_norm.contains("soundcloud") || name_norm.contains("саундклауд") {
        out.extend_from_slice(&[
            "в саундклауде",
            "на саундклауде",
            "с саундклауда",
            "из саундклауда",
            "через саундклауд",
            "на саундклауд",
            "саундклауд",
            "саундклауде",
            "саундклауда",
            "на саунд клауде",
            "в саунд клауде",
            "на саунд клауд",
            "саунд клауд",
            "саунд клауде",
            "soundcloud",
        ]);
    }
    if id_norm.contains("spotify") || name_norm.contains("spotify") || name_norm.contains("спотифай") {
        out.extend_from_slice(&[
            "в спотифае",
            "на спотифае",
            "с спотифая",
            "из спотифая",
            "через спотифай",
            "спотифай",
            "спотифае",
            "спотифая",
            "spotify",
        ]);
    }
    if id_norm.contains("yandex") || name_norm.contains("яндекс") {
        out.extend_from_slice(&[
            "в яндекс музыке",
            "на яндекс музыке",
            "с яндекс музыки",
            "из яндекс музыки",
            "через яндекс музыку",
            "яндекс музыку",
            "яндекс музыке",
            "яндекс музыка",
            "яндекс музыки",
            "ямузыку",
            "ямузыке",
            "яндекс",
            "yandex music",
            "yandex",
        ]);
    }
    out
}

pub fn match_source_hint(providers: &[MusicProvider], text: &str) -> Option<String> {
    let padded = format!(
        " {} ",
        normalize_source_token(text)
    );
    if providers.iter().any(|p| p.id == "youtube")
        && YOUTUBE_PHRASES
            .iter()
            .any(|phrase| padded.contains(&format!(" {phrase} ")))
    {
        return Some("youtube".into());
    }
    for p in providers {
        if p.id == "youtube" {
            continue;
        }
        let id_norm = normalize_source_token(&p.id);
        let name_norm = normalize_source_token(&p.name);
        if provider_aliases(&id_norm, &name_norm)
            .into_iter()
            .any(|kw| padded.contains(&format!(" {kw} ")))
        {
            return Some(p.id.clone());
        }
        for candidate in [id_norm, name_norm] {
            if candidate.len() < 2 {
                continue;
            }
            for prep in ["на", "в", "во", "через", "из", "с", "по"] {
                if padded.contains(&format!(" {prep} {candidate} ")) {
                    return Some(p.id.clone());
                }
            }
        }
    }
    None
}

fn parse_music_response_state(out: &Value) -> Result<Option<Remote>, String> {
    let Some(st) = out.get("state").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    serde_json::from_value(st.clone())
        .map(Some)
        .map_err(|e| format!("состояние музыки: {e}"))
}

fn provider_label(provider: &MusicProvider) -> String {
    if provider.id == "youtube" {
        "с YouTube".into()
    } else {
        format!("({})", provider.name)
    }
}

pub(crate) fn call_timeout_secs(op: &str) -> (u64, bool) {
    let long = matches!(
        op,
        "play"
            | "play_id"
            | "play_liked"
            | "play_playlist"
            | "play_album"
            | "enqueue"
            | "propose"
            | "related"
            | "resume_saved"
            | "respond"
            | "next"
    );
    let timeout = if long {
        70
    } else if matches!(
        op,
        "cookies_set" | "account_begin" | "library" | "playlist_items" | "search" | "like" | "dislike"
    ) {
        30
    } else {
        10
    };
    (timeout, long)
}

impl Music {
    fn set_remote(&self, next: Remote) {
        let playing = next.playing;
        let active = next.active;
        let paused = next.paused && !next.playing;
        {
            let mut st = self.state.lock().unwrap();
            let was_paused = st.paused && !st.playing;
            *st = next;
            let mut at = self.paused_at.lock().unwrap();
            if paused {
                if !was_paused || at.is_none() {
                    *at = Some(Instant::now());
                }
            } else {
                *at = None;
            }
        }
        let _ = self.playing_tx.send_if_modified(|cur| {
            if *cur == playing {
                false
            } else {
                *cur = playing;
                true
            }
        });
        let _ = self.active_tx.send_if_modified(|cur| {
            if *cur == active {
                false
            } else {
                *cur = active;
                true
            }
        });
    }

    pub fn active_provider_id(&self) -> Option<String> {
        self.active_provider.lock().unwrap().clone()
    }

    pub fn state(&self) -> Remote {
        self.state.lock().unwrap().clone()
    }

    pub fn playing(&self) -> bool {
        self.state.lock().unwrap().playing || self.alice.lock().unwrap().playing()
    }

    pub fn paused_recently(&self) -> bool {
        let local_recent = self.state.lock().unwrap().paused
            && self
                .paused_at
                .lock()
                .unwrap()
                .is_some_and(|at| at.elapsed() < LOCAL_RESUME_WINDOW);
        local_recent
            || self
                .alice
                .lock()
                .unwrap()
                .paused_since()
                .is_some_and(|at| at.elapsed() < Duration::from_secs(120))
    }

    fn use_alice(&self) -> bool {
        let youtube = self.state.lock().unwrap();
        let alice = self.alice.lock().unwrap();
        !youtube.playing && alice.active() && (alice.playing() || !youtube.active)
    }

    pub async fn alice_control(&self, op: &str, args: &Value) -> Result<(), String> {
        let cmd = self.alice.lock().unwrap().command(op, args)?;
        if cmd.is_empty() { return Ok(()); }
        tokio::task::spawn_blocking(move || crate::alice::text(&cmd, true)).await.map_err(|e| e.to_string())?
    }

    pub(crate) fn resolve_provider(&self, host: &Host, requested: Option<&str>) -> Result<MusicProvider, String> {
        let providers = host.music_providers();
        if providers.is_empty() {
            return Err("Установите и включите музыкальный плагин на странице «Плагины».".into());
        }
        if let Some(raw) = requested.map(str::trim).filter(|s| !s.is_empty()) {
            if let Some(exact) = providers
                .iter()
                .find(|p| p.id.eq_ignore_ascii_case(raw) || p.name.to_lowercase() == raw.to_lowercase())
            {
                return Ok(exact.clone());
            }
            if let Some(matched) = providers.iter().find(|p| matches_requested_source(p, raw)) {
                return Ok(matched.clone());
            }
            let avail: Vec<String> = providers
                .iter()
                .map(|p| format!("{} ({})", p.name, p.id))
                .collect();
            return Err(format!(
                "Музыкальный плагин «{raw}» не найден. Доступны: {}",
                avail.join(", ")
            ));
        }
        let active_id = self.active_provider_id();
        let is_active = self.state.lock().unwrap().active;
        if let Some(id) = active_id
            && is_active
            && let Some(active) = providers.iter().find(|p| p.id == id)
        {
            return Ok(active.clone());
        }
        if let Some(yandex) = providers.iter().find(|p| p.id == "yandex-music") {
            return Ok(yandex.clone());
        }
        Ok(providers.into_iter().next().unwrap())
    }

    pub async fn transport(&self, host: &Host, op: &str, args: Value) -> Result<(), String> {
        self.transport_with_source(host, None, op, args).await
    }

    pub async fn transport_with_source(
        &self,
        host: &Host,
        source: Option<&str>,
        op: &str,
        args: Value,
    ) -> Result<(), String> {
        if source.is_none()
            && self.use_alice()
            && matches!(op, "pause" | "resume" | "next" | "prev" | "stop" | "seek" | "related" | "like" | "dislike")
        {
            self.alice_control(op, &args).await?;
            tokio::time::sleep(Duration::from_millis(300)).await;
            return Ok(());
        }
        let target = self.resolve_provider(host, source)?;
        let switch_active = matches!(
            op,
            "play" | "play_id" | "play_liked" | "play_playlist" | "play_album" | "propose" | "resume_saved"
        );
        match self.call_resolved(host, target.clone(), op, args, switch_active).await {
            Err(ref err) if op == "dislike" && is_unsupported_op(err) => {
                self.call_resolved(host, target, "like", json!({"liked": false}), false)
                    .await
                    .map(|_| ())
            }
            other => other.map(|_| ()),
        }
    }

    /// Ставит на паузу активный провайдер и музыку Алисы, сохраняя активный трек для продолжения.
    pub async fn pause_all(&self, host: &Host) {
        let pause_alice = self.alice.lock().unwrap().playing();
        let active_target = self.active_provider_id().and_then(|id| host.music_provider(&id));
        self.cancel.send_modify(|n| *n = n.wrapping_add(1));
        let pause_plugins = async {
            if let Some(target) = active_target {
                let _ = self.call_resolved(host, target, "pause", Value::Null, false).await;
            } else {
                let providers = host.music_providers();
                futures_util::future::join_all(providers.into_iter().map(|p| async move {
                    let _ = p.runtime
                        .request("music", json!({"op": "pause", "args": Value::Null}), Duration::from_secs(3))
                        .await;
                }))
                .await;
            }
        };
        let _ = tokio::join!(pause_plugins, async {
            if pause_alice { let _ = self.alice_control("pause", &Value::Null).await; }
        });
    }

    pub async fn stop_all(&self, host: &Host) {
        let stop_alice = self.alice.lock().unwrap().active();
        let providers = host.music_providers();
        self.cancel.send_modify(|n| *n = n.wrapping_add(1));
        *self.active_provider.lock().unwrap() = None;
        self.set_remote(Remote::default());
        let stop_plugins = futures_util::future::join_all(providers.into_iter().map(|p| async move {
            let _ = p.runtime
                .request("music", json!({"op": "stop", "args": Value::Null}), Duration::from_secs(3))
                .await;
        }));
        let _ = tokio::join!(stop_plugins, async {
            if stop_alice { let _ = self.alice_control("stop", &Value::Null).await; }
        });
    }

    pub async fn cancel_loading(&self, host: &Host) {
        let target = self.resolve_provider(host, None);
        self.cancel.send_modify(|n| *n = n.wrapping_add(1));
        let should_stop = {
            let s = self.state.lock().unwrap();
            !s.playing && !s.paused
        };
        if should_stop && let Ok(target) = target {
            let _ = self.call_resolved(host, target, "stop", Value::Null, false).await;
        }
    }

    pub async fn alice_started(&self, host: &Host) {
        let from_button = {
            let mut button = self.button.lock().unwrap();
            let from_button = button.at.is_some_and(|at| at.elapsed() < Duration::from_secs(4));
            if !from_button { button.youtube_pause = false; }
            from_button
        };
        if from_button {
            let playing = self.alice.lock().unwrap().playing();
            if playing { let _ = self.alice_control("pause", &Value::Null).await; }
        } else if self.state().playing {
            let _ = self.call(host, "pause", Value::Null).await;
        }
    }

    pub async fn pause_button(&self, host: &Host) {
        let next = {
            let youtube = self.state.lock().unwrap();
            let alice = self.alice.lock().unwrap();
            let mut button = self.button.lock().unwrap();
            // одно нажатие приходит дважды: с кнопки и строкой «Toggle play/pause» из журнала Алисы (#63)
            if button.at.is_some_and(|at| at.elapsed() < Duration::from_millis(1000)) {
                return;
            }
            if youtube.playing {
                button.at = Some(Instant::now());
                button.youtube_pause = true;
                "pause"
            } else if youtube.paused && !alice.playing() && (button.youtube_pause || alice.paused_since().is_none()) {
                button.at = Some(Instant::now());
                button.youtube_pause = false;
                "resume"
            } else { return; }
        };
        let _ = self.call(host, next, Value::Null).await;
    }

    fn init_history(&self, data_dir: &Path, providers: &[MusicProvider]) {
        let _ = self.data_dir.set(data_dir.to_path_buf());
        if !providers.is_empty() {
            let mut names = self.provider_names.lock().unwrap();
            for p in providers {
                if !p.name.trim().is_empty() {
                    names.insert(p.id.clone(), p.name.clone());
                }
            }
        }
        let mut ledger = self.recent.lock().unwrap();
        if !ledger.loaded {
            ledger.entries = load_recent_entries(&data_dir.join(RECENT_HISTORY_FILE));
            ledger.loaded = true;
        }
    }

    fn resolve_source_name(&self, provider_id: &str) -> String {
        if let Some(name) = self.provider_names.lock().unwrap().get(provider_id).cloned()
            && !name.trim().is_empty()
        {
            return name;
        }
        default_source_name(provider_id)
    }

    fn record_recent(&self, provider_id: &str, provider_name: Option<&str>, track: &Value) {
        let Some(clean_track) = normalize_history_track(track) else {
            return;
        };
        let id = track_id(&clean_track);
        let source_name = provider_name
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| self.resolve_source_name(provider_id));
        let history_path = self.data_dir.get().map(|dir| dir.join(RECENT_HISTORY_FILE));

        let bytes_to_save = {
            let mut ledger = self.recent.lock().unwrap();
            if !ledger.loaded {
                if let Some(ref path) = history_path {
                    ledger.entries = load_recent_entries(path);
                }
                ledger.loaded = true;
            }
            if let Some(first) = ledger.entries.first_mut()
                && first.source == provider_id
                && track_id(&first.track) == id
            {
                let enriched = merge_track_fields(&mut first.track, &clean_track, true);
                let name_changed = first.source_name != source_name && !source_name.is_empty();
                if !enriched && !name_changed {
                    return;
                }
                if name_changed {
                    first.source_name = source_name;
                }
            } else {
                let mut stored = clean_track;
                if let Some(prev) = ledger
                    .entries
                    .iter()
                    .find(|e| e.source == provider_id && track_id(&e.track) == id)
                {
                    merge_track_fields(&mut stored, &prev.track, false);
                }
                ledger
                    .entries
                    .retain(|e| !(e.source == provider_id && track_id(&e.track) == id));
                ledger.entries.insert(
                    0,
                    RecentEntry {
                        source: provider_id.to_owned(),
                        source_name,
                        track: stored,
                        updated_ms: jiff::Timestamp::now().as_millisecond(),
                    },
                );
                ledger.entries.truncate(RECENT_HISTORY_MAX);
            }
            history_path
                .as_ref()
                .and_then(|_| serde_json::to_vec(&ledger.entries).ok())
        };

        if let (Some(path), Some(bytes)) = (history_path, bytes_to_save) {
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                rt.spawn_blocking(move || {
                    let _ = crate::settings::write_atomic(&path, &bytes, 0o600);
                });
            } else {
                let _ = crate::settings::write_atomic(&path, &bytes, 0o600);
            }
        }
    }

    pub fn event(&self, name: &str, data: Value) {
        self.event_from("youtube", name, data);
    }

    pub fn event_from(&self, provider_id: &str, name: &str, data: Value) {
        match name {
            "music.state" => {
                if let Ok(st) = serde_json::from_value::<Remote>(data) {
                    let mut active = self.active_provider.lock().unwrap();
                    let cur_active = self.state.lock().unwrap().active;
                    if active.as_deref().is_some_and(|id| id != provider_id)
                        && cur_active
                        && !st.playing
                        && !st.active
                    {
                        return;
                    }
                    if st.active || st.playing {
                        *active = Some(provider_id.to_owned());
                    } else if active.as_deref() == Some(provider_id) {
                        *active = None;
                    }
                    drop(active);
                    if st.playing {
                        self.record_recent(provider_id, None, &st.cur);
                    }
                    self.set_remote(st);
                }
            }
            "exit" => {
                let mut active = self.active_provider.lock().unwrap();
                if active.as_deref().is_none_or(|id| id == provider_id) {
                    *active = None;
                    drop(active);
                    self.cancel.send_modify(|n| *n = n.wrapping_add(1));
                    self.set_remote(Remote::default());
                }
            }
            _ => {}
        }
    }

    pub async fn call_provider(
        &self,
        host: &Host,
        provider_id: &str,
        op: &str,
        args: Value,
    ) -> Result<Value, String> {
        let target = host.music_provider(provider_id).ok_or_else(|| {
            format!("Установите и включите плагин «{provider_id}» на странице «Плагины».")
        })?;
        let switch_active = matches!(
            op,
            "play" | "play_id" | "play_liked" | "play_playlist" | "play_album" | "propose" | "resume_saved"
        );
        self.call_resolved(host, target, op, args, switch_active).await
    }

    pub async fn call(&self, host: &Host, op: &str, args: Value) -> Result<Value, String> {
        let target = self.resolve_provider(host, None)?;
        if op == "resume" {
            // «Алиса, продолжи»: её плеер продолжит и свой трек — его старт в ближайшие секунды
            // побочный, гасим его, а не нашу музыку (#63)
            let mut button = self.button.lock().unwrap();
            if button.at.is_none_or(|at| at.elapsed() >= Duration::from_millis(1000)) {
                button.at = Some(Instant::now());
            }
        }
        let switch_active = matches!(
            op,
            "play" | "play_id" | "play_liked" | "play_playlist" | "play_album" | "propose" | "resume_saved"
        );
        self.call_resolved(host, target, op, args, switch_active).await
    }

    async fn call_resolved(
        &self,
        host: &Host,
        target: MusicProvider,
        op: &str,
        args: Value,
        switch_active: bool,
    ) -> Result<Value, String> {
        self.init_history(&host.data_dir, std::slice::from_ref(&target));
        if op == "stop" {
            self.cancel.send_modify(|n| *n = n.wrapping_add(1));
        }
        if switch_active {
            if self.alice.lock().unwrap().playing() {
                let _ = self.alice_control("pause", &Value::Null).await;
            }
            let prev_id = self.active_provider_id();
            if let Some(prev_id) = prev_id
                && prev_id != target.id
            {
                if let Some(prev) = host.music_provider(&prev_id) {
                    let _ = tokio::time::timeout(
                        Duration::from_secs(3),
                        prev.runtime.request(
                            "music",
                            json!({"op": "stop", "args": Value::Null}),
                            Duration::from_secs(3),
                        ),
                    )
                    .await;
                }
                *self.active_provider.lock().unwrap() = Some(target.id.clone());
                self.set_remote(Remote::default());
            }
        }
        let mut cancel = self.cancel.subscribe();
        let (timeout, cancellable) = call_timeout_secs(op);
        let request = target.runtime.request(
            "music",
            json!({"op": op, "args": args}),
            Duration::from_secs(timeout),
        );
        let out = tokio::select! {
            biased;
            _ = cancel.changed(), if cancellable => return Err("операция отменена".into()),
            result = request => result?,
        };
        let err = out
            .get("error")
            .and_then(Value::as_str)
            .filter(|e| !e.is_empty())
            .map(str::to_owned);
        if let Some(st) = parse_music_response_state(&out)? {
            let plays_now = self.state.lock().unwrap().active;
            let mut active = self.active_provider.lock().unwrap();
            // Ответ неактивного источника на library/search: его покой не затирает играющий плагин (#65).
            let other_plays = plays_now && active.as_deref().is_some_and(|id| id != target.id);
            if !(other_plays && !st.active && !st.playing) {
                if st.active || st.playing {
                    *active = Some(target.id.clone());
                } else if active.as_deref() == Some(target.id.as_str()) {
                    *active = None;
                }
                drop(active);
                self.set_remote(st);
            }
        } else if err.is_none() {
            if op == "stop" {
                let mut active = self.active_provider.lock().unwrap();
                if active.as_deref().is_none_or(|id| id == target.id) {
                    *active = None;
                    drop(active);
                    self.set_remote(Remote::default());
                }
            } else if matches!(
                op,
                "play" | "play_id" | "play_liked" | "play_playlist" | "play_album" | "resume_saved"
            ) {
                let val = out.get("value").unwrap_or(&out);
                let track = val.get("track").unwrap_or(val);
                let synthesized = Remote {
                    playing: true,
                    active: true,
                    paused: false,
                    cur: track.clone(),
                    status: format!("Играет «{}»", title(track)),
                    ..Default::default()
                };
                *self.active_provider.lock().unwrap() = Some(target.id.clone());
                self.set_remote(synthesized);
            }
        }
        if let Some(err) = err {
            return Err(err);
        }
        let val = out.get("value").cloned().unwrap_or(Value::Null);
        let should_record = switch_active
            || matches!(op, "next" | "related" | "prev");
        if should_record {
            let state_track = out.get("state").and_then(|s| s.get("cur"));
            let val_track = val.get("track").unwrap_or(&val);
            if let Some(st_tr) = state_track
                && !track_id(st_tr).is_empty()
                && !track_title(st_tr).is_empty()
            {
                self.record_recent(&target.id, Some(&target.name), st_tr);
            } else {
                self.record_recent(&target.id, Some(&target.name), val_track);
            }
        }
        Ok(val)
    }

    /// Плагин выполнил быструю команду сам (или его включили с телефона и он сообщил в ответе).
    /// Если он играет — поступаем как после своего play: прежний источник останавливаем, Алису
    /// ставим на паузу и следим за плагином, чтобы работали карточка, «пауза» и приглушение.
    pub async fn adopt_from_command(&self, host: &Host, provider_id: &str, state: Option<Value>) {
        self.init_history(&host.data_dir, &[]);
        let Some(target) = host.music_provider(provider_id) else { return };
        let st = match state {
            Some(v) => serde_json::from_value::<Remote>(v).ok(),
            None => {
                let out = tokio::time::timeout(
                    Duration::from_secs(3),
                    target.runtime.request("music", json!({"op": "state", "args": Value::Null}), Duration::from_secs(3)),
                )
                .await
                .ok()
                .and_then(Result::ok);
                out.and_then(|out| {
                    let v = out.get("state").filter(|v| !v.is_null()).unwrap_or(&out).clone();
                    serde_json::from_value::<Remote>(v).ok()
                })
            }
        };
        let Some(st) = st.filter(|st| st.active || st.playing) else { return };
        let prev = self.active_provider_id();
        if let Some(prev) = prev.filter(|p| p != provider_id)
            && let Some(old) = host.music_provider(&prev)
        {
            let _ = tokio::time::timeout(
                Duration::from_secs(3),
                old.runtime.request("music", json!({"op": "stop", "args": Value::Null}), Duration::from_secs(3)),
            )
            .await;
        }
        *self.active_provider.lock().unwrap() = Some(provider_id.to_owned());
        if st.playing && self.alice.lock().unwrap().playing() {
            let _ = self.alice_control("pause", &Value::Null).await;
        }
        if st.playing || st.active {
            self.record_recent(&target.id, Some(&target.name), &st.cur);
        }
        log::info!("музыка: источник «{provider_id}» включил музыку сам — слежу за ним");
        self.set_remote(st);
    }

    async fn sync_non_push_state(&self, host: &Host, target: &MusicProvider) -> Result<(), String> {
        self.init_history(&host.data_dir, std::slice::from_ref(target));
        let out = target
            .runtime
            .request(
                "music",
                json!({"op": "state", "args": Value::Null}),
                Duration::from_secs(3),
            )
            .await?;
        let was_playing = self.state().playing;
        let state_val = out.get("state").filter(|v| !v.is_null()).unwrap_or(&out);
        if let Ok(st) = serde_json::from_value::<Remote>(state_val.clone()) {
            self.event_from(&target.id, "music.state", json!(st));
            if !was_playing && st.playing && self.alice.lock().unwrap().playing() {
                let _ = self.alice_control("pause", &Value::Null).await;
            }
            if !st.active && !st.playing && self.active_provider_id().as_deref() == Some(target.id.as_str()) {
                *self.active_provider.lock().unwrap() = None;
            }
        }
        let _ = host;
        Ok(())
    }

    pub async fn snapshot(&self, host: &Host) -> Value {
        let providers = host.music_providers();
        self.init_history(&host.data_dir, &providers);
        let sources: Vec<Value> = providers
            .iter()
            .map(|p| json!({"id": p.id, "name": p.name}))
            .collect();
        let selected = self.resolve_provider(host, None).ok();
        let selected_id = selected.as_ref().map(|p| p.id.clone());

        let selected_fut = async {
            match &selected {
                Some(target) => match self
                    .call_resolved(host, target.clone(), "snapshot", Value::Null, false)
                    .await
                {
                    Ok(mut v) => {
                        if let Some(obj) = v.as_object_mut() {
                            if obj
                                .get("source")
                                .and_then(Value::as_str)
                                .is_none_or(str::is_empty)
                            {
                                obj.insert("source".into(), json!(target.id));
                            }
                            if obj
                                .get("source_name")
                                .and_then(Value::as_str)
                                .is_none_or(str::is_empty)
                            {
                                obj.insert("source_name".into(), json!(target.name));
                            }
                        }
                        v
                    }
                    Err(_) => {
                        let s = self.state();
                        json!({
                            "source": target.id,
                            "source_name": target.name,
                            "playing": s.playing,
                            "paused": s.paused,
                            "repeat": s.repeat,
                            "track": s.cur,
                            "pos": s.pos,
                            "status": s.status,
                        })
                    }
                },
                None => {
                    let s = self.state();
                    json!({"source":"youtube", "playing":s.playing,"paused":s.paused,"repeat":s.repeat,"track":s.cur,"pos":s.pos})
                }
            }
        };

        let others_fut = futures_util::future::join_all(
            providers
                .iter()
                .filter(|p| selected_id.as_deref() != Some(p.id.as_str()))
                .map(|p| async move {
                    let res = tokio::time::timeout(
                        Duration::from_secs(2),
                        p.runtime.request(
                            "music",
                            json!({"op": "snapshot", "args": Value::Null}),
                            Duration::from_secs(2),
                        ),
                    )
                    .await;
                    let items = match res {
                        Ok(Ok(out)) => extract_snapshot_history(&out),
                        _ => Vec::new(),
                    };
                    (p.id.clone(), p.name.clone(), items)
                }),
        );

        let (mut music, other_histories) = tokio::join!(selected_fut, others_fut);

        let mut provider_histories = Vec::with_capacity(providers.len());
        if let Some(target) = &selected {
            let selected_items = music
                .get("history")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            provider_histories.push((target.id.clone(), target.name.clone(), selected_items));
        }
        provider_histories.extend(other_histories);

        let installed_ids: HashSet<&str> = providers.iter().map(|p| p.id.as_str()).collect();
        let ledger_entries: Vec<RecentEntry> = {
            let ledger = self.recent.lock().unwrap();
            ledger
                .entries
                .iter()
                .filter(|e| installed_ids.is_empty() || installed_ids.contains(e.source.as_str()))
                .cloned()
                .collect()
        };
        let merged_history = merge_histories(&ledger_entries, &provider_histories, UNIFIED_HISTORY_MAX);

        if let Some(obj) = music.as_object_mut() {
            obj.insert("history".into(), Value::Array(merged_history.clone()));
            obj.insert("sources".into(), Value::Array(sources.clone()));
        }
        if self.use_alice() {
            let mut alice = self.alice.lock().unwrap().snapshot();
            alice["history"] = Value::Array(merged_history);
            alice["sources"] = Value::Array(sources);
            return alice;
        }
        music
    }

    pub async fn play(&self, host: &Host, query: &str, queue: bool) -> String {
        self.play_with_source(host, query, None, queue).await
    }

    pub async fn play_with_source(
        &self,
        host: &Host,
        query: &str,
        source: Option<&str>,
        queue: bool,
    ) -> String {
        let providers = host.music_providers();
        let inferred_source = if source.is_none() {
            match_source_hint(&providers, query)
        } else {
            None
        };
        let effective_source = source.or(inferred_source.as_deref());
        let stripped = strip_source_phrases(query, &providers);
        let intent = if stripped.trim().is_empty() {
            parse_query_intent(query)
        } else {
            parse_query_intent(&stripped).or_else(|| parse_query_intent(query))
        };
        if let Some(intent) = intent {
            return match intent {
                PlayIntent::Liked { shuffle } => {
                    self.play_liked_with_source(host, effective_source, shuffle, queue)
                        .await
                }
                PlayIntent::Playlist { query, shuffle } => {
                    self.play_playlist_with_source(host, effective_source, &query, shuffle, queue)
                        .await
                }
            };
        }
        let provider = match self.resolve_provider(host, effective_source) {
            Ok(p) => p,
            Err(e) => return format!("Не получилось: {e}"),
        };
        let propose = recommendation(query);
        let mut used_propose = propose && !queue;
        let op = if queue {
            "enqueue"
        } else if used_propose {
            "propose"
        } else {
            "play"
        };
        let result = self
            .call_resolved(
                host,
                provider.clone(),
                op,
                json!({"query": query}),
                !queue,
            )
            .await;
        let result = match result {
            Err(ref err) if used_propose && provider.id != "youtube" && is_unsupported_op(err) => {
                used_propose = false;
                self.call_resolved(
                    host,
                    provider.clone(),
                    "play",
                    json!({"query": query}),
                    true,
                )
                .await
            }
            other => other,
        };
        match result {
            Ok(v) if queue => format!("В очереди: {}.", title(&v)),
            Ok(Value::String(s)) if used_propose => format!(
                "{s} Ролик ещё не включён. Дождись ответа человека и передай его в music_control."
            ),
            Ok(v) => format!("Включил {}: {}.", provider_label(&provider), title(&v)),
            Err(e) => format!("Не получилось: {e}"),
        }
    }

    pub async fn play_liked(&self, host: &Host, shuffle: bool, queue: bool) -> String {
        self.play_liked_with_source(host, None, shuffle, queue).await
    }

    pub async fn play_liked_with_source(
        &self,
        host: &Host,
        source: Option<&str>,
        shuffle: bool,
        queue: bool,
    ) -> String {
        let provider = match self.resolve_provider(host, source) {
            Ok(p) => p,
            Err(e) => return format!("Не получилось: {e}"),
        };
        let args = json!({"shuffle": shuffle, "queue": queue});
        match self
            .call_resolved(host, provider.clone(), "play_liked", args, !queue)
            .await
        {
            Ok(v) => {
                let track = v.get("track").unwrap_or(&v);
                if queue {
                    format!("Добавил понравившиеся в очередь: {}.", title(track))
                } else {
                    format!(
                        "Включил понравившиеся {}: {}.",
                        provider_label(&provider),
                        title(track)
                    )
                }
            }
            Err(e) => format!("Не получилось: {e}"),
        }
    }

    pub async fn play_playlist(
        &self,
        host: &Host,
        query: &str,
        shuffle: bool,
        queue: bool,
    ) -> String {
        self.play_playlist_with_source(host, None, query, shuffle, queue)
            .await
    }

    pub async fn play_playlist_with_source(
        &self,
        host: &Host,
        source: Option<&str>,
        query: &str,
        shuffle: bool,
        queue: bool,
    ) -> String {
        let provider = match self.resolve_provider(host, source) {
            Ok(p) => p,
            Err(e) => return format!("Не получилось: {e}"),
        };
        let args = json!({"query": query, "shuffle": shuffle, "queue": queue});
        match self
            .call_resolved(host, provider.clone(), "play_playlist", args, !queue)
            .await
        {
            Ok(v) => {
                let track = v.get("track").unwrap_or(&v);
                let pl = v
                    .get("playlist")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if queue {
                    if pl.is_empty() {
                        format!("Добавил плейлист в очередь: {}.", title(track))
                    } else {
                        format!("Добавил плейлист «{pl}» в очередь: {}.", title(track))
                    }
                } else if pl.is_empty() {
                    format!(
                        "Включил плейлист {}: {}.",
                        provider_label(&provider),
                        title(track)
                    )
                } else {
                    format!("Включил плейлист «{pl}»: {}.", title(track))
                }
            }
            Err(e) => format!("Не получилось: {e}"),
        }
    }

    pub async fn play_intent(&self, host: &Host, text: &str) -> Option<String> {
        let providers = host.music_providers();
        if providers.is_empty() {
            return None;
        }
        let source = match_source_hint(&providers, text);
        let stripped_src = strip_source_phrases(text, &providers);
        let intent = parse_play_intent(&stripped_src)?;
        Some(match intent {
            PlayIntent::Liked { shuffle } => {
                self.play_liked_with_source(host, source.as_deref(), shuffle, false)
                    .await
            }
            PlayIntent::Playlist { query, shuffle } => {
                self.play_playlist_with_source(host, source.as_deref(), &query, shuffle, false)
                    .await
            }
        })
    }

    pub async fn control(&self, host: &Host, text: &str) -> Option<String> {
        let command = command(text);
        if self.use_alice() && let Some((op, args, answer)) = &command {
            if *op == "status" { return Some(self.alice.lock().unwrap().description()); }
            return Some(match self.alice_control(op, args).await {
                Ok(()) if *op == "related" => "Переключаю трек.".into(),
                Ok(()) => (*answer).into(),
                Err(e) => format!("Не получилось: {e}"),
            });
        }
        if self.state().proposal {
            match self.call(host, "respond", json!({"text":text})).await {
                Ok(v) if v["ok"].as_bool() == Some(true) => {
                    return Some(v["answer"].as_str().unwrap_or("").into());
                }
                Err(e) => return Some(format!("Не получилось: {e}")),
                _ => {}
            }
        }
        if !self.state().active {
            return None;
        }
        let (op, args, answer) = command?;
        if op == "status" {
            return Some(self.state().status);
        }
        Some(match self.call(host, op, args).await {
            Err(ref e) if op == "dislike" && is_unsupported_op(e) => {
                match self.call(host, "like", json!({"liked": false})).await {
                    Ok(_) => "Убрал лайк.".into(),
                    Err(err) => format!("Не получилось: {err}"),
                }
            }
            Err(e) => format!("Не получилось: {e}"),
            Ok(v) if op == "related" => format_related_reply(v, false, answer),
            Ok(_) => answer.into(),
        })
    }
}

/// Приводит ответ провайдера на `op = "related"` / `"next"` к формату `Включил «...».`,
/// чтобы `played_music_title` и автозакрытие диалога срабатывали для любого плагина.
pub fn format_related_reply(value: Value, is_proposal: bool, fallback: &str) -> String {
    match value {
        Value::String(s) => {
            let trimmed = s.trim();
            if !is_proposal
                && !trimmed.is_empty()
                && !trimmed.contains('?')
                && !trimmed.starts_with("Включил")
                && !trimmed.starts_with("Не ")
                && !trimmed.starts_with("Остановлено")
                && !trimmed.starts_with("Нашёл")
            {
                format!("Включил «{trimmed}».")
            } else {
                s
            }
        }
        Value::Object(_) if !is_proposal => format!("Включил «{}».", title(&value)),
        _ => fallback.into(),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PlayIntent {
    Liked { shuffle: bool },
    Playlist { query: String, shuffle: bool },
}

const PLAY_VERBS: &[&str] = &[
    "включи ",
    "поставь ",
    "запусти ",
    "давай ",
    "найди ",
    "сыграй ",
    "воспроизведи ",
];

const SHUFFLE_PHRASES: &[&str] = &[
    "в случайном порядке",
    "случайном порядке",
    "вперемешку",
    "перемешай",
    "перемешать",
    "шафл",
    "рандомно",
    "рандом",
];

const YOUTUBE_PHRASES: &[&str] = &[
    "youtube music",
    "ютуб музыку",
    "ютуб музыка",
    "ютуб музыке",
    "на youtube",
    "в youtube",
    "с youtube",
    "из youtube",
    "по youtube",
    "youtube",
    "на ютубе",
    "в ютубе",
    "с ютуба",
    "из ютуба",
    "по ютубу",
    "на ютуб",
    "в ютуб",
    "с ютуб",
    "ютубе",
    "ютуба",
    "ютубу",
    "ютуб",
    "на ютьюбе",
    "с ютьюба",
    "ютьюбе",
    "ютьюба",
    "ютьюб",
];

const LIKED_TARGETS: &[&str] = &[
    "мои лайки",
    "лайки",
    "лайкнутые",
    "лайкнутые треки",
    "лайкнутые песни",
    "лайкнутые видео",
    "лайкнутая музыка",
    "лайкнутую музыку",
    "понравившиеся",
    "понравившееся",
    "мое понравившееся",
    "понравившиеся треки",
    "понравившиеся песни",
    "понравившиеся видео",
    "понравившуюся музыку",
    "понравившаяся музыка",
    "понравившиеся ролики",
    "мои понравившиеся",
    "мои понравившиеся треки",
    "мои понравившиеся песни",
    "мне нравится",
    "мое любимое",
    "любимое",
    "твое любимое",
    "мои любимые",
    "любимые",
    "твои любимые",
    "мои любимые треки",
    "мои любимые песни",
    "мою любимую музыку",
    "моя любимая музыка",
    "любимые треки",
    "любимые песни",
    "любимую музыку",
    "любимая музыка",
    "избранное",
    "мое избранное",
    "мои избранные",
    "избранные треки",
    "избранные песни",
    "мои избранные треки",
    "избранную музыку",
    "треки из лайков",
    "песни из лайков",
    "музыку из лайков",
];

const PLAYLIST_PREFIXES: &[&str] = &[
    "мой плейлист ",
    "свой плейлист ",
    "сохраненный плейлист ",
    "личный плейлист ",
    "плейлист ",
];

fn remove_whole_phrase(padded: &str, phrase: &str) -> (String, bool) {
    let pat = format!(" {phrase} ");
    if !padded.contains(&pat) {
        return (padded.to_string(), false);
    }
    let replaced = padded.replace(&pat, " ");
    let collapsed = replaced.split_whitespace().collect::<Vec<_>>().join(" ");
    (format!(" {collapsed} "), true)
}

fn strip_source_phrases(text: &str, providers: &[MusicProvider]) -> String {
    if wants_keep_talking(text) {
        return text.to_string();
    }
    let mut work = format!(" {} ", fastcmd::norm_text(text));
    for p in providers {
        if p.id == "youtube" {
            continue;
        }
        let id_norm = normalize_source_token(&p.id);
        let name_norm = normalize_source_token(&p.name);
        for kw in provider_aliases(&id_norm, &name_norm) {
            let (next, _) = remove_whole_phrase(&work, kw);
            work = next;
        }
        for candidate in [id_norm, name_norm] {
            if candidate.len() < 2 {
                continue;
            }
            for prep in ["на", "в", "во", "через", "из", "с", "по"] {
                let (next, _) = remove_whole_phrase(&work, &format!("{prep} {candidate}"));
                work = next;
            }
        }
    }
    work.trim().to_string()
}

fn clean_play_tokens(normalized: &str) -> (String, bool) {
    let mut work = format!(
        " {} ",
        normalized.split_whitespace().collect::<Vec<_>>().join(" ")
    );
    let mut shuffle = false;
    for phrase in SHUFFLE_PHRASES {
        let (next, hit) = remove_whole_phrase(&work, phrase);
        work = next;
        shuffle |= hit;
    }
    for phrase in YOUTUBE_PHRASES {
        let (next, _) = remove_whole_phrase(&work, phrase);
        work = next;
    }
    let trimmed = work.trim();
    let trimmed = trimmed
        .strip_prefix("пожалуйста ")
        .unwrap_or(trimmed)
        .strip_suffix(" пожалуйста")
        .unwrap_or(trimmed)
        .trim();
    (trimmed.to_string(), shuffle)
}

fn classify_target(target: &str, shuffle: bool) -> Option<PlayIntent> {
    let target = target.trim();
    if LIKED_TARGETS.contains(&target) {
        return Some(PlayIntent::Liked { shuffle });
    }
    for prefix in PLAYLIST_PREFIXES {
        if let Some(rest) = target.strip_prefix(prefix) {
            let name = rest.trim();
            if name.is_empty() {
                return None;
            }
            if LIKED_TARGETS.contains(&name) || matches!(name, "из лайков" | "из моих лайков") {
                return Some(PlayIntent::Liked { shuffle });
            }
            return Some(PlayIntent::Playlist {
                query: name.to_string(),
                shuffle,
            });
        }
    }
    None
}

pub fn parse_play_intent(text: &str) -> Option<PlayIntent> {
    if wants_keep_talking(text) {
        return None;
    }
    let lower = text.to_lowercase().replace('ё', "е");
    if lower.contains("яндекс") || lower.contains("алис") {
        return None;
    }
    let stripped = fastcmd::strip_lead(&fastcmd::norm_text(text));
    let (cleaned, shuffle) = clean_play_tokens(&stripped);
    let verb_rest = PLAY_VERBS.iter().find_map(|v| cleaned.strip_prefix(v))?;
    classify_target(verb_rest, shuffle)
}

pub fn parse_play_intent_any_source(text: &str) -> Option<PlayIntent> {
    if wants_keep_talking(text) {
        return None;
    }
    let mut work = format!(" {} ", fastcmd::norm_text(text));
    for kw in provider_aliases("yandex music", "яндекс музыка") {
        let (next, _) = remove_whole_phrase(&work, kw);
        work = next;
    }
    for phrase in [
        "на яндексе",
        "в яндексе",
        "с яндекса",
        "из яндекса",
        "по яндексу",
        "на ямузыке",
        "в ямузыке",
        "с ямузыки",
        "из ямузыки",
        "через ямузыку",
    ] {
        let (next, _) = remove_whole_phrase(&work, phrase);
        work = next;
    }
    parse_play_intent(work.trim())
}

pub fn parse_query_intent(query: &str) -> Option<PlayIntent> {
    let lower = query.to_lowercase().replace('ё', "е");
    if lower.contains("яндекс") || lower.contains("алис") {
        return None;
    }
    let norm = fastcmd::norm_text(query);
    let (cleaned, shuffle) = clean_play_tokens(&norm);
    let target = PLAY_VERBS
        .iter()
        .find_map(|v| cleaned.strip_prefix(v))
        .unwrap_or(&cleaned);
    classify_target(target, shuffle)
}

fn title(v: &Value) -> &str {
    v.get("Title")
        .or_else(|| v.get("title"))
        .and_then(Value::as_str)
        .unwrap_or("трек")
}

fn recommendation(text: &str) -> bool {
    let t = fastcmd::strip_lead(&fastcmd::norm_text(text));
    if [
        "рекомендац",
        "рекомендован",
        "что нибудь ",
        "подбери ",
        "выбери ",
        "предложи ",
    ]
    .iter()
    .any(|p| t.starts_with(p))
    {
        return true;
    }
    if ["мои рекомендации", "что то интересное"].contains(&t.as_str())
    {
        return true;
    }
    ["включи ", "поставь ", "запусти ", "давай ", "найди "]
        .iter()
        .any(|p| t.starts_with(p))
        && [
            "мои рекомендации",
            "моих рекомендац",
            "из рекомендац",
            "что нибудь",
            "что то интересное",
            "послушать",
            "чтобы болтало на фоне",
            "сам ",
            "самому",
            "на свой вкус",
        ]
        .iter()
        .any(|p| t.contains(p))
}

/// Целиком (не префиксом) — «стоп» для музыки: префиксом «выключи» поймал бы и «выключи свет».
const STOP_WORDS: &[&str] = &[
    "выключи", "выключить", "выруби", "вырубить", "вырубай", "выключай", "останови", "остановить", "отключи",
    "отключить", "хватит", "off", "выключи все", "выключи это", "выруби это",
];

pub fn command(text: &str) -> Option<(&'static str, Value, &'static str)> {
    let lowered = text
        .to_lowercase()
        .replace('ё', "е")
        .replace([',', '.', '!', '?'], " ");
    let t = fastcmd::strip_lead(&lowered)
        .trim_matches(|c: char| c.is_whitespace() || ",.!?".contains(c))
        .trim_start_matches("пожалуйста ")
        .trim_end_matches(" пожалуйста")
        .trim()
        .to_string();
    let starts = |s: &[&str]| s.iter().any(|p| t.starts_with(p));
    let simple = |op, answer| Some((op, Value::Null, answer));
    if starts(&[
        "что играет",
        "что сейчас играет",
        "что за пес",
        "что за трек",
        "кто поет",
        "как называется пес",
    ]) {
        return simple("status", "");
    }
    if matches!(t.as_str(), "сначала" | "с начала" | "в начало")
        || starts(&[
            "включи сначала",
            "поставь сначала",
            "сначала трек",
            "сначала песню",
            "сначала музыку",
            "сначала видео",
            "сначала ролик",
            "в начало трека",
            "в начало песни",
            "в начало видео",
            "в начало ролика",
        ])
    {
        return Some(("seek", json!({"delta":0,"abs":true}), "С начала."));
    }
    if starts(&[
        "перемот",
        "промот",
        "мотни",
        "вперед на",
        "назад на",
        "отмотай",
    ]) || ((starts(&["пропуст", "вперед "])) && has_seek_duration(&t))
    {
        let (delta, abs) = seek(&t);
        return Some(("seek", json!({"delta":delta,"abs":abs}), "Перемотал."));
    }
    if matches!(t.as_str(), "продолжи" | "продолжить" | "продолжай" | "продолжайте")
        || starts(&[
            "продолжи музык",
            "продолжай музык",
            "продолжи трек",
            "продолжай трек",
            "продолжи пес",
            "продолжай пес",
            "продолжи воспроизвед",
            "продолжай воспроизвед",
            "продолжи игра",
            "продолжай игра",
            "продолжи видео",
            "продолжи ролик",
            "сними с пауз",
            "сними пауз",
            "играй дальше",
        ])
    {
        return simple("resume", "Продолжаю.");
    }
    if starts(&[
        "пауза",
        "на паузу",
        "поставь на паузу",
        "останови музыку",
        "приостанов",
        "стоп",
    ]) || t == "stop"
    {
        return simple("pause", "Пауза.");
    }
    if starts(&["выключи музыку", "выключи песню", "выруби музыку"])
        || STOP_WORDS.contains(&t.as_str())
        || starts(&["выключить музыку", "выключи ютуб", "выключи youtube", "выключи подкаст", "выключи видео", "останови воспроизведение"])
    {
        return simple("stop", "Выключил.");
    }
    // Модель иногда шлёт команду одним словом или по-английски.
    match t.as_str() {
        "pause" | "пауза" => return simple("pause", "Пауза."),
        "resume" | "play" | "продолжить" => return simple("resume", "Продолжаю."),
        "next" | "skip" => return Some(("related", json!({"expected":""}), "")),
        _ => {}
    }
    if starts(&[
        "на повтор",
        "на репит",
        "включи повтор",
        "поставь на повтор",
        "поставь на репит",
        "включи репит",
        "повтор трека",
        "повторяй",
    ]) {
        return Some(("repeat", json!({"on": true}), "Повтор включён."));
    }
    if starts(&[
        "выключи повтор",
        "убери повтор",
        "выключи репит",
        "убери репит",
        "без повтора",
        "отключи повтор",
        "не повторяй",
    ]) {
        return Some(("repeat", json!({"on": false}), "Повтор выключен."));
    }
    if matches!(
        t.as_str(),
        "переключи" | "переключить" | "дальше" | "следующий" | "следующая" | "следующую" | "следующее"
    ) || starts(&[
        "следующий трек",
        "следующую песню",
        "следующая песня",
        "следующую композицию",
        "следующее видео",
        "следующий ролик",
        "включи следующ",
        "поставь следующ",
        "другую песню",
        "другой трек",
        "переключи трек",
        "переключить трек",
        "переключи песню",
        "переключить песню",
        "переключи музыку",
        "переключить музыку",
        "переключи видео",
        "переключить видео",
        "переключи ролик",
        "переключить ролик",
        "переключи на следующ",
        "переключить на следующ",
        "переключи на друг",
        "переключить на друг",
        "переключи дальше",
        "переключи вперед",
        "дальше трек",
        "дальше песню",
        "дальше музыку",
        "включи похож",
        "поставь похож",
    ]) {
        return Some(("related", json!({"expected":""}), ""));
    }
    if starts(&[
        "поставь лайк",
        "лайкни",
        "нравится этот трек",
        "добавь в лайки",
        "добавь в понравившиеся",
    ]) || t == "лайк"
    {
        return Some(("like", json!({"liked": true}), "Поставил лайк."));
    }
    if starts(&[
        "убери лайк",
        "сними лайк",
        "удали лайк",
        "убери из лайков",
        "убери из понравившихся",
        "удали из лайков",
        "удали из понравившихся",
    ]) {
        return Some(("like", json!({"liked": false}), "Убрал лайк."));
    }
    if starts(&[
        "поставь дизлайк",
        "дизлайкни",
        "не нравится этот трек",
        "не нравится эта песня",
        "мне не нравится этот трек",
        "мне не нравится эта песня",
    ]) || t == "дизлайк"
    {
        return Some(("dislike", Value::Null, "Поставил дизлайк."));
    }
    None
}

fn seek(t: &str) -> (f64, bool) {
    for word in t.split_whitespace() {
        if let Some((m, s)) = word.split_once(':') {
            if let (Ok(m), Ok(s)) = (m.parse::<u32>(), s.parse::<u32>()) {
                if s < 60 {
                    return ((m as f64) * 60.0 + s as f64, true);
                }
            }
        }
    }
    let words: Vec<_> = t.split_whitespace().collect();
    let mut total = 0.0;
    for (i, w) in words.iter().enumerate() {
        let n = match *w {
            "полминуты" => {
                total += 30.0;
                continue;
            }
            "минуту" if i == 0 || amount(words[i - 1]).is_none() => {
                total += 60.0;
                continue;
            }
            _ => amount(w),
        };
        if let Some(n) = n {
            let unit = words.get(i + 1).copied().unwrap_or("");
            total += n * if unit.starts_with("мин")
                || *w == "полторы"
                || (*w == "пару" && unit.is_empty())
            {
                60.0
            } else {
                1.0
            };
        }
    }
    if total == 0.0 {
        total = 30.0;
    }
    if t.contains("назад") || t.contains("отмотай") {
        total = -total;
    }
    (total, t.contains("на отметку") || t.contains("на позицию"))
}
fn has_seek_duration(t: &str) -> bool {
    t.split_whitespace().skip(1).any(|w| {
        amount(w).is_some()
            || matches!(w, "полминуты" | "минуту" | "секунду" | "секунд" | "минут")
            || w.split_once(':')
                .is_some_and(|(m, s)| m.parse::<u32>().is_ok() && s.parse::<u32>().is_ok())
    })
}
fn amount(w: &str) -> Option<f64> {
    Some(match w {
        "одну" | "один" => 1.0,
        "два" | "две" | "пару" => 2.0,
        "три" => 3.0,
        "четыре" => 4.0,
        "пять" => 5.0,
        "десять" => 10.0,
        "пятнадцать" => 15.0,
        "двадцать" => 20.0,
        "тридцать" => 30.0,
        "сорок" => 40.0,
        "пятьдесят" => 50.0,
        "полторы" => 1.5,
        _ => w.parse().ok()?,
    })
}

pub const MUSIC_MAX_GAIN: f64 = 0.95;
pub const MUSIC_DUCK_RATIO: f64 = 0.22;
pub const MUSIC_DUCK_MAX_GAIN: f64 = 0.18;

pub fn music_gain(percent: i64, duck: bool) -> f64 {
    let base = MUSIC_MAX_GAIN * (percent.clamp(10, 100) as f64 / 100.0);
    if duck {
        (base * MUSIC_DUCK_RATIO).min(MUSIC_DUCK_MAX_GAIN)
    } else {
        base
    }
}

/// Разрешать ли быструю передачу музыкальной команды Алисе (блокируем, если явно указан музыкальный плагин).
pub fn allow_alice_music(providers: &[MusicProvider], yandex_music: bool, text: &str) -> bool {
    yandex_music && match_source_hint(providers, text).is_none()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AlarmStreamTarget {
    pub provider_id: &'static str,
    pub op: &'static str,
    pub args: Value,
    pub canonical_url: String,
}

fn valid_yt_id(id: &str) -> bool {
    id.len() == 11
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
}

fn valid_yt_playlist_id(id: &str) -> bool {
    (2..=180).contains(&id.len())
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}

fn is_digits_id(id: &str) -> bool {
    (1..=24).contains(&id.len()) && id.bytes().all(|c| c.is_ascii_digit())
}

fn valid_ym_owner(owner: &str) -> bool {
    (1..=128).contains(&owner.len())
        && owner
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
}

fn valid_ym_uuid(uuid: &str) -> bool {
    (1..=128).contains(&uuid.len())
        && uuid
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.' | b':'))
}

/// Разбирает ссылку на YouTube или Яндекс Музыку для стриминга в будильнике.
pub fn parse_alarm_stream_url(raw: &str) -> Result<AlarmStreamTarget, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("Укажите ссылку на трек или плейлист.".into());
    }
    if trimmed.chars().count() > 512 || trimmed.chars().any(char::is_control) {
        return Err("Слишком длинная или некорректная ссылка.".into());
    }
    let url = reqwest::Url::parse(trimmed)
        .or_else(|_| reqwest::Url::parse(&format!("https://{trimmed}")))
        .map_err(|_| "Не удалось разобрать ссылку.".to_string())?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err("Разрешены только обычные http/https ссылки без пароля.".into());
    }
    let Some(host_raw) = url.host_str() else {
        return Err("В ссылке отсутствует домен.".into());
    };
    let host = host_raw.to_ascii_lowercase();

    if host == "youtu.be" || host == "youtube.com" || host.ends_with(".youtube.com") {
        let segs: Vec<&str> = url
            .path_segments()
            .map(|s| s.filter(|seg| !seg.is_empty()).collect())
            .unwrap_or_default();
        if host == "youtu.be" {
            if let Some(&id) = segs.first()
                && valid_yt_id(id)
            {
                return Ok(AlarmStreamTarget {
                    provider_id: "youtube",
                    op: "play_id",
                    args: json!({"id": id}),
                    canonical_url: format!("https://www.youtube.com/watch?v={id}"),
                });
            }
            return Err("Некорректная короткая ссылка YouTube.".into());
        }
        let path = url.path().trim_matches('/');
        let vid = if path == "watch" {
            url.query_pairs()
                .find(|(k, v)| k == "v" && valid_yt_id(v))
                .map(|(_, v)| v.into_owned())
        } else if segs.len() >= 2
            && matches!(segs[0], "shorts" | "live" | "embed")
            && valid_yt_id(segs[1])
        {
            Some(segs[1].to_string())
        } else {
            None
        };
        if let Some(id) = vid {
            let prefix = if host == "music.youtube.com" {
                "https://music.youtube.com/watch?v="
            } else {
                "https://www.youtube.com/watch?v="
            };
            return Ok(AlarmStreamTarget {
                provider_id: "youtube",
                op: "play_id",
                args: json!({"id": id}),
                canonical_url: format!("{prefix}{id}"),
            });
        }
        if path == "playlist" || path == "watch" {
            if let Some(pid) = url
                .query_pairs()
                .find(|(k, v)| k == "list" && valid_yt_playlist_id(v))
                .map(|(_, v)| v.into_owned())
            {
                return Ok(AlarmStreamTarget {
                    provider_id: "youtube",
                    op: "play_playlist",
                    args: json!({"id": pid}),
                    canonical_url: format!("https://www.youtube.com/playlist?list={pid}"),
                });
            }
        }
        return Err("Укажите ссылку на видео, трек или плейлист YouTube.".into());
    }

    if host.starts_with("music.yandex.") && host.len() > "music.yandex.".len() {
        let segs: Vec<&str> = url
            .path_segments()
            .map(|s| s.filter(|seg| !seg.is_empty()).collect())
            .unwrap_or_default();
        match segs.as_slice() {
            ["album", aid, "track", tid, ..] if is_digits_id(aid) && is_digits_id(tid) => {
                return Ok(AlarmStreamTarget {
                    provider_id: "yandex-music",
                    op: "play_id",
                    args: json!({"id": tid}),
                    canonical_url: format!("https://music.yandex.ru/album/{aid}/track/{tid}"),
                });
            }
            ["track", tid, ..] if is_digits_id(tid) => {
                return Ok(AlarmStreamTarget {
                    provider_id: "yandex-music",
                    op: "play_id",
                    args: json!({"id": tid}),
                    canonical_url: format!("https://music.yandex.ru/track/{tid}"),
                });
            }
            ["album", aid, ..] if is_digits_id(aid) => {
                return Ok(AlarmStreamTarget {
                    provider_id: "yandex-music",
                    op: "play_album",
                    args: json!({"id": aid}),
                    canonical_url: format!("https://music.yandex.ru/album/{aid}"),
                });
            }
            ["users", owner, "playlists", kind, ..] if valid_ym_owner(owner) && is_digits_id(kind) => {
                return Ok(AlarmStreamTarget {
                    provider_id: "yandex-music",
                    op: "play_playlist",
                    args: json!({"owner": owner, "kind": kind}),
                    canonical_url: format!("https://music.yandex.ru/users/{owner}/playlists/{kind}"),
                });
            }
            ["playlists", uuid, ..] if valid_ym_uuid(uuid) => {
                return Ok(AlarmStreamTarget {
                    provider_id: "yandex-music",
                    op: "play_playlist",
                    args: json!({"uuid": uuid}),
                    canonical_url: format!("https://music.yandex.ru/playlists/{uuid}"),
                });
            }
            _ => {
                return Err("Укажите ссылку на трек, альбом или плейлист Яндекс Музыки.".into());
            }
        }
    }

    Err("Поддерживаются только ссылки на YouTube и Яндекс Музыку.".into())
}

/// Распознаёт голосовую команду «поставь эту песню на будильник» (и естественные вариации),
/// не перехватывая обычную установку будильника по времени («поставь будильник на 7 утра»).
pub fn is_set_current_track_as_alarm(text: &str) -> bool {
    let norm = fastcmd::strip_lead(&fastcmd::norm_text(text));
    let trimmed = norm
        .trim_start_matches("пожалуйста ")
        .trim_end_matches(" пожалуйста")
        .trim();
    if trimmed.is_empty() || trimmed.chars().any(|c| c.is_ascii_digit()) {
        return false;
    }
    let words: Vec<&str> = trimmed.split_whitespace().collect();
    if words.len() < 3 || words.len() > 14 || !words.iter().any(|w| w.starts_with("будильник")) {
        return false;
    }
    const BLOCK_TIME_WORDS: &[&str] = &[
        "утра", "вечера", "ночи", "днем", "час", "часа", "часов", "через", "минут", "минуты",
        "минуту", "секунд", "секунды", "секунду", "завтра", "послезавтра", "будням", "выходным",
        "полчаса", "половине",
    ];
    if words.iter().any(|w| BLOCK_TIME_WORDS.contains(w)) {
        return false;
    }
    const SET_VERBS: &[&str] = &[
        "постав", "установ", "сдела", "назнач", "выбер", "сохран", "запиш", "зада", "привяж",
        "использу",
    ];
    if !words.iter().any(|w| SET_VERBS.iter().any(|v| w.starts_with(v))) {
        return false;
    }
    const DEMO_WORDS: &[&str] = &["эту", "этот", "эта", "ту", "текущ", "играющ", "данн", "такую"];
    const MUSIC_NOUNS: &[&str] = &["песн", "трек", "музык", "мелод", "композиц", "звук"];
    let has_demo = words.iter().any(|w| DEMO_WORDS.iter().any(|d| w.starts_with(d)));
    let has_music = words.iter().any(|w| MUSIC_NOUNS.iter().any(|m| w.starts_with(m)));
    if has_demo && has_music {
        return true;
    }
    let padded = format!(" {trimmed} ");
    [
        " это на будильник",
        " это будильником",
        " эту на будильник",
        " этот на будильник",
        " ее на будильник",
        " ее будильником",
        " его на будильник",
        " его будильником",
        " сейчас играет ",
        " что играет ",
        " которая играет ",
        " который играет ",
    ]
    .iter()
    .any(|p| padded.contains(p))
}

/// Извлекает каноническую ссылку (YouTube / Яндекс Музыка) и название для озвучки из текущего трека.
pub fn alarm_stream_from_track(provider_id: Option<&str>, cur: &Value) -> Result<(String, String), String> {
    let url = cur
        .get("Url")
        .or_else(|| cur.get("url"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let id = cur
        .get("ID")
        .or_else(|| cur.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let title_str = cur
        .get("Title")
        .or_else(|| cur.get("title"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    let author_str = cur
        .get("Author")
        .or_else(|| cur.get("author"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();

    let display_name = if !author_str.is_empty()
        && !title_str.is_empty()
        && !title_str.to_lowercase().contains(&author_str.to_lowercase())
    {
        format!("{author_str} — {title_str}")
    } else if !title_str.is_empty() {
        title_str.to_string()
    } else {
        "этот трек".to_string()
    };

    let candidate = if !url.is_empty() {
        if let Ok(target) = parse_alarm_stream_url(url) {
            return Ok((target.canonical_url, display_name));
        }
        String::new()
    } else {
        String::new()
    };
    let _ = candidate;

    match provider_id {
        Some("youtube") if !id.is_empty() => {
            let target = parse_alarm_stream_url(&format!("https://www.youtube.com/watch?v={id}"))?;
            Ok((target.canonical_url, display_name))
        }
        Some("yandex-music") if !id.is_empty() => {
            let target = parse_alarm_stream_url(&format!("https://music.yandex.ru/track/{id}"))?;
            Ok((target.canonical_url, display_name))
        }
        _ if id.is_empty() && url.is_empty() => {
            Err("Сейчас ничего не играет. Сначала включите песню из Яндекс Музыки или YouTube.".into())
        }
        _ => Err("На будильник можно поставить треки из YouTube или Яндекс Музыки.".into()),
    }
}

impl Music {
    /// Возвращает ссылку и название текущего (или недавно поставленного на паузу) трека для будильника.
    pub async fn current_alarm_stream(&self, host: &Host) -> Result<(String, String), String> {
        let mut provider_id = self.active_provider_id();
        let mut st = self.state();
        let active_or_recent = st.playing || st.paused || st.active || self.paused_recently();
        if active_or_recent
            && let Ok(found) = alarm_stream_from_track(provider_id.as_deref(), &st.cur)
        {
            return Ok(found);
        }
        if let Some(pid) = provider_id.clone()
            && let Some(target) = host.music_provider(&pid)
            && let Ok(out) = tokio::time::timeout(
                Duration::from_secs(3),
                target
                    .runtime
                    .request("music", json!({"op": "state", "args": Value::Null}), Duration::from_secs(3)),
            )
            .await
            .unwrap_or_else(|_| Err("timeout".into()))
        {
            let v = out.get("state").filter(|v| !v.is_null()).unwrap_or(&out);
            if let Ok(remote) = serde_json::from_value::<Remote>(v.clone()) {
                st = remote;
                if st.playing || st.paused || st.active {
                    provider_id = Some(pid);
                    if let Ok(found) = alarm_stream_from_track(provider_id.as_deref(), &st.cur) {
                        return Ok(found);
                    }
                }
            }
        }
        if self.alice.lock().unwrap().playing() {
            return Err("Сейчас играет музыка Алисы — для будильника включите трек в Яндекс Музыке или YouTube.".into());
        }
        if active_or_recent
            && let Err(e) = alarm_stream_from_track(provider_id.as_deref(), &st.cur)
        {
            return Err(e);
        }
        Err("Сейчас ничего не играет. Включите песню в Яндекс Музыке или YouTube и повторите.".into())
    }
}

/// Сохраняет текущую играющую песню как стандартную мелодию будильника по умолчанию.
pub async fn set_current_track_as_default_alarm(
    music: &Music,
    host: &Host,
    store: &crate::settings::Store,
    data_dir: &std::path::Path,
) -> String {
    let (canonical_url, display_name) = match music.current_alarm_stream(host).await {
        Ok(v) => v,
        Err(msg) => return msg,
    };
    if let Err(e) = store.update(|s| -> std::io::Result<()> {
        s.alarm_stream_url = canonical_url.clone();
        Ok(())
    }) {
        log::warn!("будильник по умолчанию: не удалось сохранить ссылку ({e})");
        return "Не удалось сохранить мелодию будильника.".into();
    }
    let _ = crate::sounds::delete_alarm_sound(data_dir);
    log::info!("будильник по умолчанию: установлен трек «{display_name}» ({canonical_url})");
    format!("Поставил «{display_name}» на будильник по умолчанию.")
}

fn watch_spotify_connect(music: Arc<Music>, host: Arc<Host>) {
    tokio::spawn(async move {
        let marker = std::path::Path::new("/data/opt/soloist/remote-ctl.json");
        let mut was_playing = false;
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if !marker.is_file() {
                was_playing = false;
                continue;
            }
            if music.active_provider_id().as_deref() == Some("spotify") {
                was_playing = music.state().playing;
                continue;
            }
            let Some(provider) = host.music_provider("spotify") else { continue };
            let Ok(out) = provider.runtime.request("music", json!({"op":"state"}), Duration::from_secs(2)).await else { continue };
            let state = out.get("state").unwrap_or(&out);
            let playing = state["playing"] == true;
            if playing && !was_playing {
                music.adopt_from_command(&host, "spotify", Some(state.clone())).await;
            }
            was_playing = playing;
        }
    });
}

pub fn volume_loop(
    music: Arc<Music>,
    host: Arc<Host>,
    duck: impl Fn() -> bool + Send + 'static,
    music_volume: impl Fn() -> i64 + Send + 'static,
    gain_scale: impl Fn() -> f64 + Send + 'static,
) {
    watch_spotify_connect(music.clone(), host.clone());
    tokio::spawn(async move {
        let mut playing_rx = music.playing_tx.subscribe();
        let mut active_rx = music.active_tx.subscribe();
        let mut last_vol: Option<(String, f64)> = None;
        let mut spotify_ducked = false;
        let mut duck_unsupported: HashSet<String> = HashSet::new();
        let mut state_unsupported: HashSet<String> = HashSet::new();
        let mut last_state_poll = Instant::now() - Duration::from_secs(10);
        loop {
            while !*playing_rx.borrow_and_update() && !*active_rx.borrow_and_update() {
                last_vol = None;
                tokio::select! {
                    r = playing_rx.changed() => if r.is_err() { return; },
                    r = active_rx.changed() => if r.is_err() { return; },
                }
            }
            let active_id = music.active_provider_id();
            let provider = active_id
                .as_deref()
                .and_then(|id| host.music_provider(id))
                .or_else(|| host.music_providers().into_iter().next());
            if *playing_rx.borrow() {
                let ducked = duck();
                let v = music_gain(music_volume(), ducked) * gain_scale().clamp(0.0, 1.0);
                if let Some(ref p) = provider
                    && !duck_unsupported.contains(&p.id)
                    && last_vol
                        .as_ref()
                        .is_none_or(|(id, prev)| id != &p.id || (*prev - v).abs() > 1e-4)
                {
                    match p.runtime.notify("volume", json!({"v": v})).await {
                        Ok(()) => {
                            last_vol = Some((p.id.clone(), v));
                            if p.id == "spotify" && spotify_ducked != ducked {
                                spotify_ducked = ducked;
                                log::info!("Spotify: приглушение {}, коэффициент {:.3}", if ducked { "включено" } else { "выключено" }, v);
                            }
                        }
                        Err(err) if is_unsupported_op(&err) => {
                            duck_unsupported.insert(p.id.clone());
                        }
                        Err(_) => {}
                    }
                }
            } else {
                last_vol = None;
            }
            if let Some(ref p) = provider
                && !p.pushes_state
                && !state_unsupported.contains(&p.id)
                && last_state_poll.elapsed() >= Duration::from_secs(1)
            {
                last_state_poll = Instant::now();
                if let Err(err) = music.sync_non_push_state(&host, p).await
                    && is_unsupported_op(&err)
                {
                    state_unsupported.insert(p.id.clone());
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
}

/// Музыка Алисы на время разговора с Джарвисом становится тише (громкостью её плеера
/// Джарвис не управляет, поэтому убавляется Master, а голос Джарвиса идёт мимо него).
pub fn alice_duck_loop(music: Arc<Music>, talking: impl Fn() -> bool + Send + 'static) {
    tokio::spawn(async move {
        let mut hold = AliceDuck::default();
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let alice_playing = music.alice.lock().unwrap().playing();
            let own_music = music.state().playing;
            let ducked = crate::speakervol::is_ducked();
            match hold.step(talking(), alice_playing, own_music, ducked, Instant::now()) {
                Some(DuckAction::Duck) => {
                    if tokio::task::spawn_blocking(crate::speakervol::duck_begin).await.unwrap_or(false) {
                        log::info!("музыка Алисы: тише на время разговора");
                    }
                }
                Some(DuckAction::Restore) => {
                    let _ = tokio::task::spawn_blocking(crate::speakervol::duck_end).await;
                    log::info!("музыка Алисы: разговор закончен, громкость обратно");
                }
                None => {}
            }
        }
    });
}

#[derive(Debug, PartialEq)]
enum DuckAction {
    Duck,
    Restore,
}

#[derive(Default)]
struct AliceDuck {
    talking: bool,
    idle_since: Option<Instant>,
}

impl AliceDuck {
    const RESTORE_AFTER: Duration = Duration::from_millis(1000);

    /// Приглушаем только в начале разговора: музыку, которую Алиса включила по просьбе
    /// в этом же разговоре, не трогаем. Громкость возвращаем, когда разговор закончился
    /// (приглушить мог и плеер Джарвиса перед первой фразой — смотрим на `ducked`).
    fn step(&mut self, talking: bool, alice_playing: bool, own_music: bool, ducked: bool, now: Instant) -> Option<DuckAction> {
        let started = talking && !self.talking;
        self.talking = talking;
        if talking {
            self.idle_since = None;
            return (started && alice_playing && !own_music && !ducked).then_some(DuckAction::Duck);
        }
        if !ducked {
            self.idle_since = None;
            return None;
        }
        let since = *self.idle_since.get_or_insert(now);
        if now.duration_since(since) < Self::RESTORE_AFTER {
            return None;
        }
        self.idle_since = None;
        Some(DuckAction::Restore)
    }
}

pub fn played_music_title(tool_name: &str, result: &str) -> Option<String> {
    match tool_name {
        "play_music" => {
            for prefix in [
                "Включил с YouTube:",
                "Включил понравившиеся с YouTube:",
                "Включил плейлист с YouTube:",
                "Включил:",
            ] {
                if let Some(rest) = result.strip_prefix(prefix) {
                    return Some(rest.trim().trim_end_matches('.').to_string());
                }
            }
            for prefix in [
                "Включил Мою волну (",
                "Включил (",
                "Включил понравившиеся (",
                "Включил плейлист (",
            ] {
                if let Some((_, rest)) = result.strip_prefix(prefix).and_then(|s| s.split_once("):")) {
                    return Some(rest.trim().trim_end_matches('.').to_string());
                }
            }
            if let Some(rest) = result.strip_prefix("Включил Мою волну:") {
                return Some(rest.trim().trim_end_matches('.').to_string());
            }
            result
                .strip_prefix("Включил плейлист «")
                .and_then(|s| s.split_once("»:"))
                .map(|(_, title)| title.trim().trim_end_matches('.').to_string())
        }
        "music_control" => result
            .strip_prefix("Включил «")
            .and_then(|s| s.strip_suffix("».").or_else(|| s.strip_suffix('»')))
            .map(|s| s.trim().to_string()),
        _ => None,
    }
}

pub fn wants_keep_talking(text: &str) -> bool {
    let lower = text.to_lowercase().replace('ё', "е");
    lower.contains('?')
        || [
            "не отключай",
            "не выключай",
            "не закрывай",
            "останься",
            "поболта",
            "поговори",
            "расскажи",
            "объясни",
            "подскажи",
            "какая погода",
            "сколько врем",
            "что такое",
            "кто такой",
            "кто такая",
            "почему ",
            "зачем ",
            "как сдела",
        ]
        .iter()
        .any(|p| lower.contains(p))
}

pub fn should_auto_close_after_music(
    played_title: Option<&str>,
    other_tools: bool,
    keep_talking: bool,
    answer: &str,
) -> bool {
    let Some(title) = played_title else {
        return false;
    };
    !other_tools
        && !keep_talking
        && !answer.contains('?')
        && answer.chars().count() <= title.chars().count() + 100
}

#[derive(Default)]
pub struct MusicTurnTracker {
    played_title: Option<String>,
    other_tools: bool,
    keep_talking: bool,
}

impl MusicTurnTracker {
    pub fn note_other(&mut self) {
        self.other_tools = true;
    }

    pub fn observe_tool(&mut self, name: &str, args: &str, result: &str) {
        if name == "play_music" || name == "music_control" {
            if let Ok(v) = serde_json::from_str::<Value>(args)
                && v.get("keep_talking").and_then(Value::as_bool) == Some(true)
            {
                self.keep_talking = true;
            }
            if let Some(title) = played_music_title(name, result) {
                if !self.other_tools {
                    self.played_title = Some(title);
                }
            } else {
                self.other_tools = true;
            }
        } else {
            self.other_tools = true;
        }
    }

    pub fn should_close(&self, answer: &str) -> bool {
        should_auto_close_after_music(
            self.played_title.as_deref(),
            self.other_tools,
            self.keep_talking,
            answer,
        )
    }
}

fn load_recent_entries(path: &Path) -> Vec<RecentEntry> {
    std::fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Vec<RecentEntry>>(&bytes).ok())
        .map(|mut list| {
            list.retain(|e| !e.source.trim().is_empty() && !track_id(&e.track).is_empty());
            list.truncate(RECENT_HISTORY_MAX);
            list
        })
        .unwrap_or_default()
}

fn default_source_name(id: &str) -> String {
    match id {
        "youtube" => "YouTube".into(),
        "yandex-music" => "Яндекс Музыка".into(),
        other => other.to_string(),
    }
}

fn str_field<'a>(obj: &'a Map<String, Value>, keys: &[&str]) -> &'a str {
    for k in keys {
        if let Some(s) = obj.get(*k).and_then(Value::as_str).map(str::trim)
            && !s.is_empty()
        {
            return s;
        }
    }
    ""
}

fn track_id(v: &Value) -> String {
    let Some(obj) = v.as_object() else {
        return String::new();
    };
    let s = str_field(obj, &["ID", "id"]);
    if !s.is_empty() {
        return s.to_owned();
    }
    if let Some(n) = obj.get("ID").or_else(|| obj.get("id")).and_then(Value::as_i64) {
        return n.to_string();
    }
    String::new()
}

fn track_title(v: &Value) -> String {
    v.as_object()
        .map(|obj| str_field(obj, &["Title", "title"]).to_owned())
        .unwrap_or_default()
}

fn normalize_history_track(v: &Value) -> Option<Value> {
    let id = track_id(v);
    let title = track_title(v);
    if id.is_empty() || title.is_empty() {
        return None;
    }
    let src = v.as_object()?;
    let mut map = Map::new();
    map.insert("ID".into(), Value::String(id));
    map.insert("Title".into(), Value::String(title));
    let author = str_field(src, &["Author", "author"]);
    if !author.is_empty() {
        map.insert("Author".into(), Value::String(author.to_owned()));
    }
    let album = str_field(src, &["Album", "album"]);
    if !album.is_empty() {
        map.insert("Album".into(), Value::String(album.to_owned()));
    }
    let art = str_field(src, &["Art", "art", "Thumb", "thumb"]);
    if !art.is_empty() {
        map.insert("Art".into(), Value::String(art.to_owned()));
    }
    let url = str_field(src, &["Url", "url"]);
    if !url.is_empty() {
        map.insert("Url".into(), Value::String(url.to_owned()));
    }
    if let Some(dur) = src.get("Duration").or_else(|| src.get("duration")).filter(|d| !d.is_null()) {
        map.insert("Duration".into(), dur.clone());
    }
    if let Some(upd) = src.get("Updated").or_else(|| src.get("updated")).filter(|u| !u.is_null()) {
        map.insert("Updated".into(), upd.clone());
    }
    Some(Value::Object(map))
}

fn merge_track_fields(dst: &mut Value, src: &Value, prefer_src: bool) -> bool {
    let (Some(d_obj), Some(s_obj)) = (dst.as_object_mut(), src.as_object()) else {
        return false;
    };
    let mut changed = false;
    for key in ["Title", "Author", "Album", "Art", "Thumb", "Url"] {
        let s_val = s_obj.get(key).and_then(Value::as_str).map(str::trim).unwrap_or("");
        if s_val.is_empty() {
            continue;
        }
        let d_val = d_obj.get(key).and_then(Value::as_str).map(str::trim).unwrap_or("");
        if d_val.is_empty() || (prefer_src && d_val != s_val) {
            d_obj.insert(key.into(), Value::String(s_val.to_owned()));
            changed = true;
        }
    }
    if d_obj.get("Duration").and_then(Value::as_u64).unwrap_or(0) == 0
        && let Some(dur) = s_obj.get("Duration").and_then(Value::as_u64).filter(|&d| d > 0)
    {
        d_obj.insert("Duration".into(), json!(dur));
        changed = true;
    }
    changed
}

fn extract_snapshot_history(out: &Value) -> Vec<Value> {
    out.get("value")
        .and_then(|v| v.get("history"))
        .or_else(|| out.get("history"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

fn parse_history_timestamp_ms(v: &Value) -> i64 {
    let Some(obj) = v.as_object() else {
        return 0;
    };
    for key in ["Updated", "updated", "UpdatedAt", "updated_at", "played_at"] {
        let Some(raw) = obj.get(key) else {
            continue;
        };
        if let Some(s) = raw.as_str().map(str::trim).filter(|s| !s.is_empty()) {
            if let Ok(ts) = jiff::Timestamp::from_str(s) {
                return ts.as_millisecond();
            }
            if let Ok(n) = s.parse::<i64>() {
                return if n >= 100_000_000_000 { n } else if n > 0 { n * 1000 } else { 0 };
            }
        } else if let Some(n) = raw.as_i64() {
            if n >= 100_000_000_000 {
                return n;
            }
            if n > 0 {
                return n * 1000;
            }
        } else if let Some(f) = raw.as_f64() && f.is_finite() && f > 0.0 {
            let n = f.round() as i64;
            return if n >= 100_000_000_000 { n } else { n * 1000 };
        }
    }
    0
}

fn merge_histories(
    ledger: &[RecentEntry],
    providers: &[(String, String, Vec<Value>)],
    limit: usize,
) -> Vec<Value> {
    struct Item {
        ts_ms: i64,
        rank: usize,
        id: String,
        track: Value,
    }

    let mut by_key: BTreeMap<(String, String), Item> = BTreeMap::new();
    let mut insert_candidate = |source: &str, source_name: &str, raw_track: &Value, forced_ts_ms: i64, rank: usize| {
        let Some(mut normalized) = normalize_history_track(raw_track) else {
            return;
        };
        let id = track_id(&normalized);
        let parsed_ts = parse_history_timestamp_ms(&normalized);
        let ts_ms = forced_ts_ms.max(parsed_ts);
        if let Some(obj) = normalized.as_object_mut() {
            obj.insert("source".into(), json!(source));
            obj.insert("source_name".into(), json!(source_name));
            if ts_ms > 0 {
                obj.insert("Updated".into(), json!(ts_ms));
            }
        }
        let key = (source.to_owned(), id.clone());
        match by_key.get_mut(&key) {
            Some(existing) => {
                let newer = ts_ms > existing.ts_ms;
                merge_track_fields(&mut existing.track, &normalized, newer);
                if newer {
                    existing.ts_ms = ts_ms;
                    if let Some(obj) = existing.track.as_object_mut() {
                        obj.insert("Updated".into(), json!(ts_ms));
                    }
                }
                existing.rank = existing.rank.min(rank);
            }
            None => {
                by_key.insert(key, Item { ts_ms, rank, id, track: normalized });
            }
        }
    };

    for (idx, entry) in ledger.iter().enumerate() {
        let s_name = if entry.source_name.trim().is_empty() {
            default_source_name(&entry.source)
        } else {
            entry.source_name.clone()
        };
        insert_candidate(&entry.source, &s_name, &entry.track, entry.updated_ms, idx);
    }

    for (provider_id, provider_name, items) in providers {
        let s_name = if provider_name.trim().is_empty() {
            default_source_name(provider_id)
        } else {
            provider_name.clone()
        };
        for (idx, raw) in items.iter().enumerate() {
            insert_candidate(provider_id, &s_name, raw, 0, idx);
        }
    }

    let (mut dated, mut legacy): (Vec<Item>, Vec<Item>) =
        by_key.into_values().partition(|item| item.ts_ms > 0);
    dated.sort_by(|a, b| {
        b.ts_ms
            .cmp(&a.ts_ms)
            .then_with(|| a.rank.cmp(&b.rank))
            .then_with(|| a.id.cmp(&b.id))
    });
    legacy.sort_by(|a, b| a.rank.cmp(&b.rank).then_with(|| a.id.cmp(&b.id)));

    if legacy.is_empty() {
        return dated.into_iter().take(limit).map(|i| i.track).collect();
    }
    if dated.is_empty() {
        return legacy.into_iter().take(limit).map(|i| i.track).collect();
    }

    let legacy_reserve = legacy.len().min(limit / 3);
    let dated_cap = limit.saturating_sub(legacy_reserve).max(limit.min(dated.len()).min(limit - legacy_reserve));
    let mut out: Vec<Value> = dated.into_iter().take(dated_cap).map(|i| i.track).collect();
    let remaining = limit.saturating_sub(out.len());
    out.extend(legacy.into_iter().take(remaining).map(|i| i.track));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alice_music_ducks_for_talk_and_restores_after() {
        let t0 = Instant::now();
        let at = |ms| t0 + Duration::from_millis(ms);
        let mut h = AliceDuck::default();
        assert_eq!(h.step(true, true, false, false, at(0)), Some(DuckAction::Duck));
        assert_eq!(h.step(true, true, false, true, at(100)), None);
        // короткий провал между репликами громкость не возвращает
        assert_eq!(h.step(false, true, false, true, at(200)), None);
        assert_eq!(h.step(true, true, false, true, at(700)), None);
        assert_eq!(h.step(false, true, false, true, at(800)), None);
        assert_eq!(h.step(false, true, false, true, at(1900)), Some(DuckAction::Restore));
        assert_eq!(h.step(false, true, false, false, at(2000)), None);
        // «выключи музыку» в разговоре: громкость всё равно возвращается
        assert_eq!(h.step(true, true, false, false, at(4000)), Some(DuckAction::Duck));
        assert_eq!(h.step(false, false, false, true, at(4100)), None);
        assert_eq!(h.step(false, false, false, true, at(5200)), Some(DuckAction::Restore));
    }

    #[test]
    fn alice_music_ducked_by_player_is_restored_after_talk() {
        let t0 = Instant::now();
        let mut h = AliceDuck::default();
        // плеер Джарвиса приглушил сам перед «Да?»: цикл второй раз не приглушает, но возвращает
        assert_eq!(h.step(true, true, false, true, t0), None);
        assert_eq!(h.step(false, true, false, true, t0 + Duration::from_millis(100)), None);
        assert_eq!(h.step(false, true, false, true, t0 + Duration::from_millis(1200)), Some(DuckAction::Restore));
    }

    #[test]
    fn alice_music_started_during_talk_is_left_alone() {
        let t0 = Instant::now();
        let mut h = AliceDuck::default();
        assert_eq!(h.step(true, false, false, false, t0), None);
        // «Джарвис, включи мою волну»: Алиса заиграла посреди разговора
        assert_eq!(h.step(true, true, false, false, t0 + Duration::from_millis(500)), None);
        assert_eq!(h.step(false, true, false, false, t0 + Duration::from_secs(3)), None);
        // играет музыка Джарвиса: её приглушает свой плеер, Master не трогаем
        let mut h = AliceDuck::default();
        assert_eq!(h.step(true, true, true, false, t0), None);
        // не удалось приглушить (другая колонка): возвращать нечего
        let mut h = AliceDuck::default();
        assert_eq!(h.step(true, true, false, false, t0), Some(DuckAction::Duck));
        assert_eq!(h.step(false, true, false, false, t0 + Duration::from_secs(3)), None);
    }

    #[test]
    fn parses_controls_without_catching_questions() {
        assert!(command("расскажи как перемотать фильм").is_none());
        assert_eq!(
            command("Джарвис, перемотай назад на 2 минуты 15 секунд")
                .unwrap()
                .1,
            json!({"delta":-135.0,"abs":false})
        );
        assert_eq!(
            command("перемотай на 2:05").unwrap().1,
            json!({"delta":125.0,"abs":true})
        );
        assert_eq!(command("перемотай на полминуты").unwrap().1["delta"], 30.0);
        assert_eq!(command("пауза").unwrap().0, "pause");
    }
    #[test]
    fn resets_state_on_exit() {
        let m = Music::default();
        m.event("music.state", json!({"active":true,"playing":true}));
        assert!(m.state().playing);
        m.event("exit", Value::Null);
        assert!(!m.state().active);
    }

    #[test]
    fn foreground_player_owns_controls() {
        let m = Music::default();
        m.alice.lock().unwrap().main_log(r#"event=track_start, payload={"id":"42"}"#);
        assert!(m.use_alice());
        m.event("music.state", json!({"playing":true,"active":true}));
        assert!(!m.use_alice());
        m.event("music.state", json!({"paused":true,"active":true}));
        assert!(m.use_alice());
        m.alice.lock().unwrap().media_log("[audio stream=42] pause (position 2000)");
        assert!(!m.use_alice());
    }

    #[test]
    fn model_stop_words_stop_music_but_not_other_devices() {
        for word in ["выключить", "Выключи.", "выруби", "хватит", "выключить музыку", "выключи ютуб"] {
            assert_eq!(command(word).unwrap().0, "stop", "{word}");
        }
        assert_eq!(command("stop").unwrap().0, "pause");
        assert_eq!(command("стоп").unwrap().0, "pause");
        assert!(command("выключи свет").is_none());
        assert!(command("выключи телевизор").is_none());
        assert_eq!(command("выключи повтор").unwrap().0, "repeat");
        assert_eq!(command("pause").unwrap().0, "pause");
        assert_eq!(command("resume").unwrap().0, "resume");
        assert_eq!(command("next").unwrap().0, "related");
    }

    #[test]
    fn repeat_voice_commands_toggle_on_and_off() {
        assert_eq!(command("поставь на повтор").unwrap().1, json!({"on": true}));
        assert_eq!(command("на репит").unwrap().1, json!({"on": true}));
        assert_eq!(command("включи повтор").unwrap().0, "repeat");
        assert_eq!(command("выключи повтор").unwrap().1, json!({"on": false}));
        assert_eq!(command("не повторяй").unwrap().1, json!({"on": false}));
        assert!(command("повтори что ты сказал").is_none());
    }

    #[test]
    fn like_voice_commands_toggle_like() {
        assert_eq!(command("лайк").unwrap(), ("like", json!({"liked": true}), "Поставил лайк."));
        assert_eq!(command("поставь лайк").unwrap(), ("like", json!({"liked": true}), "Поставил лайк."));
        assert_eq!(command("Джарвис, лайкни этот трек").unwrap().1, json!({"liked": true}));
        assert_eq!(command("убери лайк").unwrap(), ("like", json!({"liked": false}), "Убрал лайк."));
        assert_eq!(command("удали из понравившихся").unwrap().1, json!({"liked": false}));
        assert_eq!(command("дизлайк").unwrap(), ("dislike", Value::Null, "Поставил дизлайк."));
        assert_eq!(command("поставь дизлайк").unwrap(), ("dislike", Value::Null, "Поставил дизлайк."));
        assert_eq!(command("дизлайкни").unwrap(), ("dislike", Value::Null, "Поставил дизлайк."));
        assert_eq!(command("не нравится этот трек").unwrap(), ("dislike", Value::Null, "Поставил дизлайк."));
    }

    #[test]
    fn auto_close_after_music_only_triggers_for_single_intent_play() {
        assert_eq!(played_music_title("play_music", "Включил с YouTube: Сало.").as_deref(), Some("Сало"));
        assert_eq!(
            played_music_title("play_music", "Включил понравившиеся с YouTube: Сало.").as_deref(),
            Some("Сало")
        );
        assert_eq!(
            played_music_title("play_music", "Включил плейлист «Lo-Fi»: Сало.").as_deref(),
            Some("Сало")
        );
        assert_eq!(
            played_music_title("play_music", "Включил плейлист с YouTube: Сало.").as_deref(),
            Some("Сало")
        );
        assert_eq!(
            played_music_title("play_music", "Включил (Яндекс Музыка): Лавина.").as_deref(),
            Some("Лавина")
        );
        assert_eq!(
            played_music_title("play_music", "Включил Мою волну (Яндекс Музыка): Лавина.").as_deref(),
            Some("Лавина")
        );
        assert_eq!(
            played_music_title("play_music", "Включил Мою волну: Лавина.").as_deref(),
            Some("Лавина")
        );
        assert_eq!(
            played_music_title("play_music", "Включил понравившиеся (VK Музыка): Трек.").as_deref(),
            Some("Трек")
        );
        assert_eq!(
            played_music_title("music_control", "Включил «Сало».").as_deref(),
            Some("Сало")
        );
        assert!(played_music_title("play_music", "В очереди: Сало.").is_none());
        assert!(
            played_music_title(
                "play_music",
                "Нашёл «Сало». Послушаем? Ролик ещё не включён."
            )
            .is_none()
        );
        assert!(played_music_title("play_music", "Не получилось: ошибка").is_none());
        assert!(played_music_title("music_control", "Пауза.").is_none());

        assert!(wants_keep_talking("Включи Сало и расскажи новости"));
        assert!(wants_keep_talking("Включи музыку?"));
        assert!(!wants_keep_talking("Включи на ютубе Сало"));

        let mut tr = MusicTurnTracker::default();
        tr.observe_tool("play_music", r#"{"query":"Сало"}"#, "Включил с YouTube: Сало.");
        assert!(tr.should_close("Включил трек «Сало» с YouTube."));
        assert!(!tr.should_close("Включил трек «Сало». Что ещё сделать?"));

        let mut tr_keep = MusicTurnTracker::default();
        tr_keep.observe_tool(
            "play_music",
            r#"{"query":"Сало","keep_talking":true}"#,
            "Включил с YouTube: Сало.",
        );
        assert!(!tr_keep.should_close("Включил Сало."));

        let mut tr_multi = MusicTurnTracker::default();
        tr_multi.observe_tool("play_music", r#"{"query":"Сало"}"#, "Включил с YouTube: Сало.");
        tr_multi.observe_tool("smart_home", r#"{"on":false}"#, "Готово.");
        assert!(!tr_multi.should_close("Включил Сало и выключил свет."));
    }

    #[test]
    fn parses_liked_and_playlist_voice_intents() {
        assert_eq!(
            parse_play_intent("Джарвис, включи мои лайки"),
            Some(PlayIntent::Liked { shuffle: false })
        );
        assert_eq!(
            parse_play_intent("включи понравившиеся треки вперемешку"),
            Some(PlayIntent::Liked { shuffle: true })
        );
        assert_eq!(
            parse_play_intent("Джарвис, включи мои лайки на ютубе"),
            Some(PlayIntent::Liked { shuffle: false })
        );
        assert_eq!(
            parse_play_intent("Джарвис, поставь плейлист lo-fi"),
            Some(PlayIntent::Playlist {
                query: "lo fi".into(),
                shuffle: false
            })
        );
        assert_eq!(
            parse_play_intent("поставь мой плейлист в машину"),
            Some(PlayIntent::Playlist {
                query: "в машину".into(),
                shuffle: false
            })
        );
        assert_eq!(
            parse_play_intent("включи плейлист lo-fi на ютубе вперемешку"),
            Some(PlayIntent::Playlist {
                query: "lo fi".into(),
                shuffle: true
            })
        );

        assert!(parse_play_intent("поставь плейлист дня на яндекс музыке").is_none());
        assert!(parse_play_intent("включи мои лайки и расскажи новости").is_none());
        assert!(parse_play_intent("включи плейлист").is_none());
        assert!(parse_play_intent("включи плейлист на ютубе").is_none());

        assert_eq!(
            parse_query_intent("мои лайки"),
            Some(PlayIntent::Liked { shuffle: false })
        );
        assert_eq!(
            parse_query_intent("плейлист Synthwave"),
            Some(PlayIntent::Playlist {
                query: "synthwave".into(),
                shuffle: false
            })
        );

        for liked in [
            "моё любимое",
            "Моё любимое",
            "Мне нравится",
            "плейлист Мне нравится",
            "избранное",
            "мои любимые треки",
        ] {
            assert_eq!(
                parse_query_intent(liked),
                Some(PlayIntent::Liked { shuffle: false }),
                "{liked}"
            );
        }
        assert_eq!(
            parse_query_intent("плейлист «Моё любимое» вперемешку"),
            Some(PlayIntent::Liked { shuffle: true })
        );
        assert!(parse_query_intent("Елена Темникова Моё любимое").is_none());
        assert!(parse_query_intent("MOLLY Мне нравится").is_none());

        assert_eq!(
            parse_play_intent("Джарвис, включи плейлист Мне нравится"),
            Some(PlayIntent::Liked { shuffle: false })
        );
        assert_eq!(
            parse_play_intent("Jarvis, включи моё любимое"),
            Some(PlayIntent::Liked { shuffle: false })
        );
        assert_eq!(
            parse_play_intent_any_source("Jarvis, включи плейлист Мне нравится на Яндекс.Музыке"),
            Some(PlayIntent::Liked { shuffle: false })
        );
    }

    #[test]
    fn supports_generic_music_titles_source_hints_and_provider_isolation() {
        assert_eq!(
            played_music_title("play_music", "Включил (VK Музыка): Цой - Кукушка.").as_deref(),
            Some("Цой - Кукушка")
        );
        assert_eq!(
            played_music_title("play_music", "Включил понравившиеся (VK Музыка): Мой трек.").as_deref(),
            Some("Мой трек")
        );
        assert_eq!(
            played_music_title("play_music", "Включил плейлист (VK Музыка): Рок.").as_deref(),
            Some("Рок")
        );
        assert_eq!(
            played_music_title("play_music", "Включил: Простой трек.").as_deref(),
            Some("Простой трек")
        );

        let m = Music::default();
        m.event_from("youtube", "music.state", json!({"active":true,"playing":true,"status":"YouTube"}));
        assert_eq!(m.active_provider_id().as_deref(), Some("youtube"));
        // Idle state update from another provider must not clobber the active provider.
        m.event_from("vkpymusic", "music.state", json!({"active":false,"playing":false}));
        assert_eq!(m.active_provider_id().as_deref(), Some("youtube"));
        assert!(m.state().playing);
        // Exit of inactive provider is ignored; exit of active provider resets state.
        m.event_from("vkpymusic", "exit", Value::Null);
        assert!(m.state().active);
        m.event_from("youtube", "exit", Value::Null);
        assert!(!m.state().active);
        assert_eq!(m.active_provider_id(), None);
    }

    #[test]
    fn music_gain_scales_with_user_volume_and_ducking() {
        assert!((music_gain(50, false) - 0.475).abs() < 1e-6);
        assert!((music_gain(100, false) - 0.95).abs() < 1e-6);
        assert!((music_gain(10, false) - 0.095).abs() < 1e-6);
        assert!((music_gain(0, false) - 0.095).abs() < 1e-6);
        assert!((music_gain(150, false) - 0.95).abs() < 1e-6);

        let d10 = music_gain(10, true);
        let d50 = music_gain(50, true);
        let d100 = music_gain(100, true);
        assert!(d10 < music_gain(10, false) && d10 <= MUSIC_DUCK_MAX_GAIN);
        assert!(d50 < music_gain(50, false) && d50 <= MUSIC_DUCK_MAX_GAIN);
        assert!(d100 < music_gain(100, false) && (d100 - MUSIC_DUCK_MAX_GAIN).abs() < 1e-6);
    }

    #[tokio::test]
    async fn allow_alice_music_blocks_explicit_third_party_source_hint() {
        let dir = std::env::temp_dir().join(format!("jarvis-malice-{}", crate::settings::rand_hex(6)));
        let pdir = dir.join("plugins").join("soundcloud");
        std::fs::create_dir_all(&pdir).unwrap();
        std::fs::write(
            pdir.join("plugin.json"),
            r#"{"id":"soundcloud","name":"SoundCloud","version":"0.1.0","kind":"lua","category":"media","main":"main.lua","provides":["music"]}"#,
        )
        .unwrap();
        std::fs::write(pdir.join("main.lua"), "return { music = function() return {} end }").unwrap();
        std::fs::write(dir.join("plugins.json"), r#"{"soundcloud":{"enabled":true}}"#).unwrap();

        let host = Host::new(dir.clone(), crate::plugins::Hooks::default());
        host.load().await;
        let providers = host.music_providers();
        assert!(providers.iter().any(|p| p.id == "soundcloud"), "{:?}", providers.iter().map(|p| &p.id).collect::<Vec<_>>());

        assert!(allow_alice_music(&providers, true, "включи музыку"));
        assert!(!allow_alice_music(&providers, true, "включи музыку на саундклауде"));
        assert!(!allow_alice_music(&providers, true, "включи музыку на soundcloud"));
        assert!(!allow_alice_music(&providers, false, "включи музыку"));
        assert_eq!(
            crate::fastcmd::alice_skill_for(
                "включи музыку на саундклауде",
                allow_alice_music(&providers, true, "включи музыку на саундклауде"),
            ),
            None
        );
        assert_eq!(
            crate::fastcmd::alice_skill_for(
                "включи музыку на soundcloud",
                allow_alice_music(&providers, true, "включи музыку на soundcloud"),
            ),
            None
        );
        assert!(
            crate::fastcmd::alice_skill_for(
                "включи музыку",
                allow_alice_music(&providers, true, "включи музыку"),
            )
            .is_some()
        );

        host.stop_all().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn yandex_music_aliases_matching_and_default_preference() {
        let dir = std::env::temp_dir().join(format!("jarvis-ym-{}", crate::settings::rand_hex(6)));
        for (id, name) in [("youtube", "YouTube"), ("yandex-music", "Яндекс Музыка")] {
            let pdir = dir.join("plugins").join(id);
            std::fs::create_dir_all(&pdir).unwrap();
            std::fs::write(
                pdir.join("plugin.json"),
                json!({
                    "id": id,
                    "name": name,
                    "version": "0.1.0",
                    "kind": "lua",
                    "category": "media",
                    "main": "main.lua",
                    "provides": ["music"],
                })
                .to_string(),
            )
            .unwrap();
            std::fs::write(pdir.join("main.lua"), "return { music = function() return {} end }").unwrap();
        }
        std::fs::write(
            dir.join("plugins.json"),
            r#"{"youtube":{"enabled":true},"yandex-music":{"enabled":true}}"#,
        )
        .unwrap();

        let host = Host::new(dir.clone(), crate::plugins::Hooks::default());
        host.load().await;
        let providers = host.music_providers();
        let ym = providers.iter().find(|p| p.id == "yandex-music").unwrap();

        assert_eq!(
            match_source_hint(&providers, "включи трек на яндекс музыке").as_deref(),
            Some("yandex-music")
        );
        assert_eq!(
            match_source_hint(&providers, "включи мою волну через яндекс музыку").as_deref(),
            Some("yandex-music")
        );
        assert_eq!(
            match_source_hint(&providers, "включи на ютубе").as_deref(),
            Some("youtube")
        );
        assert_eq!(
            strip_source_phrases("включи плейлист дня на яндекс музыке", &providers),
            "включи плейлист дня"
        );
        assert!(matches_requested_source(ym, "Яндекс Музыка"));
        assert!(matches_requested_source(ym, "ямузыка"));
        assert!(matches_requested_source(ym, "yandex"));

        let music = Music::default();
        assert_eq!(music.resolve_provider(&host, None).unwrap().id, "yandex-music");
        assert_eq!(music.resolve_provider(&host, Some("youtube")).unwrap().id, "youtube");
        assert_eq!(music.resolve_provider(&host, Some("яндекс")).unwrap().id, "yandex-music");

        host.stop_all().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn format_related_reply_normalizes_bare_titles_and_objects() {
        let bare = format_related_reply(json!("Killer, Baby"), false, "");
        assert_eq!(bare, "Включил «Killer, Baby».");

        let mut tr = MusicTurnTracker::default();
        tr.observe_tool("music_control", r#"{"command":"следующее"}"#, &bare);
        assert!(tr.should_close("Включил."));

        assert_eq!(
            format_related_reply(json!({"Title": "Track"}), false, ""),
            "Включил «Track»."
        );
        assert_eq!(
            format_related_reply(json!("Нашёл «Ролик». Послушаем?"), true, ""),
            "Нашёл «Ролик». Послушаем?"
        );
        assert_eq!(
            format_related_reply(json!("Остановлено."), false, ""),
            "Остановлено."
        );
        assert_eq!(
            format_related_reply(json!("Включил «Уже»."), false, ""),
            "Включил «Уже»."
        );
    }

    #[test]
    fn transport_prefixes_do_not_hijack_profile_or_general_requests() {
        for phrase in [
            "переключи",
            "переключи пожалуйста",
            "переключи трек",
            "переключи песню",
            "переключи на следующую",
            "переключи на другой трек",
            "дальше",
            "следующий",
            "следующий трек",
        ] {
            assert_eq!(command(phrase).map(|(op, _, _)| op), Some("related"), "{phrase}");
        }
        assert_eq!(command("сначала").map(|(op, _, _)| op), Some("seek"));
        assert_eq!(command("продолжи").map(|(op, _, _)| op), Some("resume"));
        assert_eq!(command("продолжи музыку").map(|(op, _, _)| op), Some("resume"));

        for non_music in [
            "переключи на аниме тян",
            "переключись на аниме тян",
            "переключи свет в зале",
            "переключи режим пылесоса",
            "дальше расскажи про историю",
            "следующий вопрос",
            "сначала включи свет",
            "продолжи рассказ",
        ] {
            assert!(command(non_music).is_none(), "must NOT treat as music control: {non_music}");
        }
    }

    #[test]
    fn paused_recently_expires_without_refreshing_on_heartbeats() {
        let music = Music::default();
        assert!(!music.paused_recently());

        let paused_state = Remote {
            playing: false,
            active: true,
            paused: true,
            ..Default::default()
        };
        music.set_remote(paused_state.clone());
        assert!(music.paused_recently());
        let first_at = *music.paused_at.lock().unwrap();
        assert!(first_at.is_some());

        std::thread::sleep(Duration::from_millis(15));
        music.set_remote(paused_state);
        assert_eq!(*music.paused_at.lock().unwrap(), first_at);

        *music.paused_at.lock().unwrap() = Some(Instant::now() - Duration::from_secs(301));
        assert!(music.state().paused);
        assert!(!music.paused_recently());

        music.set_remote(Remote {
            playing: true,
            active: true,
            paused: false,
            ..Default::default()
        });
        assert!(music.paused_at.lock().unwrap().is_none());
        assert!(!music.paused_recently());
    }

    #[test]
    fn parse_alarm_stream_url_supports_youtube_and_yandex_links() {
        let yt_short = parse_alarm_stream_url("https://youtu.be/dQw4w9WgXcQ?t=43").unwrap();
        assert_eq!(yt_short.provider_id, "youtube");
        assert_eq!(yt_short.op, "play_id");
        assert_eq!(yt_short.args, json!({"id": "dQw4w9WgXcQ"}));
        assert_eq!(yt_short.canonical_url, "https://www.youtube.com/watch?v=dQw4w9WgXcQ");

        let yt_music = parse_alarm_stream_url("https://music.youtube.com/watch?v=dQw4w9WgXcQ&si=abc").unwrap();
        assert_eq!(yt_music.provider_id, "youtube");
        assert_eq!(yt_music.op, "play_id");
        assert_eq!(yt_music.canonical_url, "https://music.youtube.com/watch?v=dQw4w9WgXcQ");

        let yt_shorts = parse_alarm_stream_url("youtube.com/shorts/dQw4w9WgXcQ").unwrap();
        assert_eq!(yt_shorts.op, "play_id");
        assert_eq!(yt_shorts.args, json!({"id": "dQw4w9WgXcQ"}));

        let yt_live = parse_alarm_stream_url("https://www.youtube.com/live/dQw4w9WgXcQ").unwrap();
        assert_eq!(yt_live.op, "play_id");
        assert_eq!(yt_live.args, json!({"id": "dQw4w9WgXcQ"}));

        let yt_pl = parse_alarm_stream_url("https://www.youtube.com/playlist?list=PL1234567890").unwrap();
        assert_eq!(yt_pl.provider_id, "youtube");
        assert_eq!(yt_pl.op, "play_playlist");
        assert_eq!(yt_pl.args, json!({"id": "PL1234567890"}));
        assert_eq!(yt_pl.canonical_url, "https://www.youtube.com/playlist?list=PL1234567890");

        let ym_album_track = parse_alarm_stream_url("https://music.yandex.ru/album/12345/track/67890?from=serp").unwrap();
        assert_eq!(ym_album_track.provider_id, "yandex-music");
        assert_eq!(ym_album_track.op, "play_id");
        assert_eq!(ym_album_track.args, json!({"id": "67890"}));
        assert_eq!(ym_album_track.canonical_url, "https://music.yandex.ru/album/12345/track/67890");

        let ym_track = parse_alarm_stream_url("https://music.yandex.com/track/67890").unwrap();
        assert_eq!(ym_track.provider_id, "yandex-music");
        assert_eq!(ym_track.op, "play_id");
        assert_eq!(ym_track.args, json!({"id": "67890"}));
        assert_eq!(ym_track.canonical_url, "https://music.yandex.ru/track/67890");

        let ym_album = parse_alarm_stream_url("https://music.yandex.ru/album/12345").unwrap();
        assert_eq!(ym_album.provider_id, "yandex-music");
        assert_eq!(ym_album.op, "play_album");
        assert_eq!(ym_album.args, json!({"id": "12345"}));
        assert_eq!(ym_album.canonical_url, "https://music.yandex.ru/album/12345");

        let ym_user_pl = parse_alarm_stream_url("https://music.yandex.ru/users/yamusic-daily/playlists/1003").unwrap();
        assert_eq!(ym_user_pl.provider_id, "yandex-music");
        assert_eq!(ym_user_pl.op, "play_playlist");
        assert_eq!(ym_user_pl.args, json!({"owner": "yamusic-daily", "kind": "1003"}));
        assert_eq!(ym_user_pl.canonical_url, "https://music.yandex.ru/users/yamusic-daily/playlists/1003");

        let ym_uuid_pl = parse_alarm_stream_url("https://music.yandex.ru/playlists/lk.ab12cd34-ef56").unwrap();
        assert_eq!(ym_uuid_pl.provider_id, "yandex-music");
        assert_eq!(ym_uuid_pl.op, "play_playlist");
        assert_eq!(ym_uuid_pl.args, json!({"uuid": "lk.ab12cd34-ef56"}));
        assert_eq!(ym_uuid_pl.canonical_url, "https://music.yandex.ru/playlists/lk.ab12cd34-ef56");

        assert!(parse_alarm_stream_url("").is_err());
        assert!(parse_alarm_stream_url("https://user:pass@youtube.com/watch?v=dQw4w9WgXcQ").is_err());
        assert!(parse_alarm_stream_url("ftp://youtube.com/watch?v=dQw4w9WgXcQ").is_err());
        assert!(parse_alarm_stream_url("https://example.com/song.mp3").is_err());
        assert!(parse_alarm_stream_url("https://youtube.com/watch?v=bad").is_err());
        assert!(parse_alarm_stream_url("https://music.yandex.ru/artist/123").is_err());
    }

    #[test]
    fn recognizes_set_current_track_as_alarm_phrases() {
        for phrase in [
            "Джарвис, поставь эту песню на будильник",
            "поставь этот трек на стандарт как будильник",
            "поставь эту музыку на будильник по умолчанию",
            "сделай эту песню будильником",
            "установи текущий трек на будильник",
            "поставь это на будильник",
            "поставь песню которая сейчас играет на будильник",
        ] {
            assert!(is_set_current_track_as_alarm(phrase), "{phrase}");
        }
        for other in [
            "поставь будильник на 7 утра",
            "поставь будильник на восемь часов",
            "поставь таймер на 5 минут",
            "включи эту песню",
            "поставь следующую песню",
            "выключи будильник",
            "какая песня стоит на будильнике",
        ] {
            assert!(!is_set_current_track_as_alarm(other), "{other}");
        }
    }

    #[test]
    fn alarm_stream_from_track_supports_youtube_and_yandex_and_rejects_others() {
        let yt = json!({"ID": "dQw4w9WgXcQ", "Title": "Never Gonna Give You Up", "Author": "Rick Astley"});
        let (url, name) = alarm_stream_from_track(Some("youtube"), &yt).unwrap();
        assert_eq!(url, "https://www.youtube.com/watch?v=dQw4w9WgXcQ");
        assert_eq!(name, "Rick Astley — Never Gonna Give You Up");

        let ym = json!({
            "ID": "67890",
            "Title": "Группа крови",
            "Author": "КИНО",
            "Url": "https://music.yandex.ru/album/12345/track/67890"
        });
        let (ym_url, ym_name) = alarm_stream_from_track(Some("yandex-music"), &ym).unwrap();
        assert_eq!(ym_url, "https://music.yandex.ru/album/12345/track/67890");
        assert_eq!(ym_name, "КИНО — Группа крови");

        let sc = json!({"ID": "999", "Title": "Track"});
        assert!(alarm_stream_from_track(Some("soundcloud"), &sc).is_err());
        assert!(alarm_stream_from_track(Some("youtube"), &json!({})).is_err());
    }

    #[tokio::test]
    async fn set_current_track_as_default_alarm_updates_store_and_clears_custom_file() {
        let dir = std::env::temp_dir().join(format!("jarvis-alarm-track-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let store = crate::settings::Store::open(dir.join("settings.json")).unwrap();
        let host = Host::new(dir.clone(), crate::plugins::Hooks::default());
        let music = Music::default();
        std::fs::write(dir.join("alarm_custom.wav"), b"RIFF").unwrap();
        music.event_from(
            "youtube",
            "music.state",
            json!({
                "playing": true,
                "active": true,
                "cur": {"ID": "dQw4w9WgXcQ", "Title": "Never Gonna Give You Up", "Author": "Rick Astley"}
            }),
        );

        let reply = set_current_track_as_default_alarm(&music, &host, &store, &dir).await;
        assert_eq!(reply, "Поставил «Rick Astley — Never Gonna Give You Up» на будильник по умолчанию.");
        assert_eq!(store.get().alarm_stream_url, "https://www.youtube.com/watch?v=dQw4w9WgXcQ");
        assert!(!crate::sounds::has_custom_alarm_sound(&dir));

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn seek_without_back_always_moves_forward_and_supports_skip_duration() {
        for phrase in [
            "перемотай на 10 секунд",
            "Джарвис, перемотай на 10 секунд",
            "промотай на 10 секунд",
            "перемотай вперёд на 10 секунд",
            "пропусти 10 секунд",
        ] {
            let (op, args, _) = command(phrase).expect(phrase);
            assert_eq!(op, "seek", "{phrase}");
            assert_eq!(args["delta"], 10.0, "{phrase}");
            assert_eq!(args["abs"], false, "{phrase}");
        }
        assert_eq!(command("перемотай на минуту").unwrap().1, json!({"delta": 60.0, "abs": false}));
        assert_eq!(command("перемотай назад на 10 секунд").unwrap().1, json!({"delta": -10.0, "abs": false}));
        assert_eq!(command("отмотай на 15 секунд").unwrap().1, json!({"delta": -15.0, "abs": false}));
        // «пропусти» без длительности не уходит в seek
        assert!(command("пропусти трек").is_none());
    }

    #[test]
    fn merge_histories_combines_and_deduplicates_sources_chronologically() {
        let ledger = vec![RecentEntry {
            source: "soundcloud".into(),
            source_name: "SoundCloud".into(),
            track: json!({"ID": "sc-1", "Title": "SC Track", "Author": "Artist"}),
            updated_ms: 1_900_000_020_000,
        }];
        let providers = vec![
            (
                "youtube".into(),
                "YouTube".into(),
                vec![
                    json!({"ID": "yt-old", "Title": "YT Old", "Updated": "2026-12-08T10:00:00Z"}),
                    json!({"ID": "dQw4w9WgXcQ", "Title": "YT New", "Updated": "2026-12-09T18:20:00Z"}),
                ],
            ),
            (
                "yandex-music".into(),
                "Яндекс Музыка".into(),
                vec![
                    json!({"ID": "1001", "Title": "YM Fresh", "Author": "Кино", "Updated": 1_900_000_050_000_i64}),
                    json!({"ID": "1002", "Title": "YM Legacy", "Author": "Ария"}),
                ],
            ),
        ];

        let merged = merge_histories(&ledger, &providers, 30);
        assert_eq!(merged.len(), 5);
        assert_eq!(merged[0]["ID"], "1001");
        assert_eq!(merged[0]["source"], "yandex-music");
        assert_eq!(merged[0]["source_name"], "Яндекс Музыка");
        assert_eq!(merged[1]["ID"], "sc-1");
        assert_eq!(merged[1]["source"], "soundcloud");
        assert_eq!(merged[2]["ID"], "dQw4w9WgXcQ");
        assert_eq!(merged[2]["source"], "youtube");
        assert_eq!(merged[3]["ID"], "yt-old");
        assert_eq!(merged[4]["ID"], "1002");
        assert_eq!(merged[4]["source"], "yandex-music");
    }
}
