use super::{Engine, INTERRUPTED, Mode, Profile, Session, Settings, voice_preview};
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

pub(super) const PHRASES: &[&str] = &[
    "Слушаю.",
    "Да?",
    "Я тут.",
    "Тут.",
    "Ага.",
    "Угу.",
    "Говори.",
    "На связи.",
    "Да, слушаю.",
    "Ну?",
    "Хм?",
    "М?",
];
/// Сколько тишины после слова ждать перед откликом: микрофон отдаёт кадры по 80 мс,
/// за это время слитное «Джарвис, выключи свет» успевает показать, что фраза продолжается.
pub(super) enum WakeCue {
    Voice(voice_preview::Sample),
    Alice,
}

pub(super) const FOLLOW_ON_GAP: Duration = Duration::from_millis(150);
const MAX_REPLY: Duration = Duration::from_millis(1400);
const CACHE_BUDGET: u64 = 2 << 20;

#[derive(Default)]
struct ManagerState {
    error: String,
    error_code: String,
    done: usize,
    total: usize,
    identity: String,
}

#[derive(Default)]
pub(super) struct WakeReplyManager {
    generation: AtomicU64,
    running: AtomicBool,
    state: Mutex<ManagerState>,
}

fn identity(profile: &Profile) -> (&str, &str, &str, &str) {
    let engine = if profile.is_classic() {
        profile.effective_tts_engine()
    } else {
        profile.engine.as_str()
    };
    let voice = if (profile.is_classic() || profile.engine == "eleven_realtime")
        && !profile.tts_voice.is_empty()
    {
        &profile.tts_voice
    } else {
        &profile.voice
    };
    // Для Gemini голос одинаков на всех Live-моделях — не привязываем кеш откликов к одной модели,
    // чтобы при переходе на запасную модель (например 2.5 Flash) отклики продолжали работать.
    let model = if engine == "gemini" {
        "gemini-live"
    } else {
        &profile.live_model
    };
    (engine, voice, model, &profile.tts_model)
}

fn profile_by_id(settings: &Settings, id: &str) -> Profile {
    let id = id.trim();
    settings
        .profiles
        .iter()
        .find(|p| !id.is_empty() && p.id == id)
        .cloned()
        .unwrap_or_else(|| settings.active_profile())
}

fn identity_key(profile: &Profile) -> String {
    let (engine, voice, model, tts_model) = identity(profile);
    format!("{engine}|{voice}|{model}|{tts_model}")
}

fn reply_name(profile: &Profile, phrase: &str) -> String {
    let mut voice = profile.clone();
    let (_, v, model, _) = identity(profile);
    voice.voice = v.into();
    if profile.engine == "gemini" {
        voice.live_model = model.into();
    }
    voice_preview::stable_sample_name(&voice, &format!("wake-reply/v1/{phrase}"))
}

fn count_ready(directory: &Path, profile: &Profile) -> usize {
    PHRASES
        .iter()
        .filter(|&&phrase| {
            let path = directory.join(reply_name(profile, phrase));
            voice_preview::Sample::read(&path).is_some_and(|s| short_enough(&s))
        })
        .count()
}

fn tts_missing_for_replies(host: &crate::plugins::Host, settings: &Settings, profile: &Profile) -> String {
    if profile.is_classic() && profile.effective_tts_engine() == "none" {
        return "Озвучка отключена (выбран режим «Без озвучки»)".into();
    }
    if profile.is_classic() && profile.effective_tts_engine() == "alice" {
        return "Штатная Алиса не отдаёт аудиофайлы для кеша откликов".into();
    }
    crate::engine::tts_missing(host, settings, profile)
}

impl Engine {
    /// Текущий статус кеша и ручной генерации быстрых откликов для активного ассистента.
    pub fn wake_reply_status(&self) -> Value {
        self.wake_reply_status_for("")
    }

    /// Статус откликов для профиля по ID (пусто или неизвестный ID — активный профиль).
    pub fn wake_reply_status_for(&self, profile_id: &str) -> Value {
        let settings = self.store.get();
        let profile = profile_by_id(&settings, profile_id);
        let (engine, voice, model, _) = identity(&profile);
        let dir = self.data.join("wake-replies");
        let ready = count_ready(&dir, &profile);
        let missing = tts_missing_for_replies(&self.host, &settings, &profile);
        let running = self.wake_replies.running.load(Ordering::Acquire);
        let id_key = identity_key(&profile);
        let st = self.wake_replies.state.lock().unwrap();
        let same_profile = st.identity == id_key;
        json!({
            "engine": engine,
            "engine_name": crate::voice_error::provider_display(engine),
            "voice": if voice.is_empty() { "по умолчанию" } else { voice },
            "model": model,
            "ready": ready,
            "total": PHRASES.len(),
            "running": running && same_profile,
            "done": if running && same_profile { st.done } else { ready },
            "error": if same_profile { &st.error } else { "" },
            "error_code": if same_profile { &st.error_code } else { "" },
            "can_generate": missing.is_empty(),
            "missing": missing,
            "profile": profile.id,
        })
    }

    /// Явный запуск генерации недостающих фраз по команде из панели.
    /// Без фоновых циклов и без прожига запасных ключей: при первом лимите сразу стоп.
    pub fn start_wake_reply_generation(self: &Arc<Self>, profile_id: &str) -> Result<Value, String> {
        let settings = self.store.get();
        let profile = profile_by_id(&settings, profile_id);
        let missing = tts_missing_for_replies(&self.host, &settings, &profile);
        if !missing.is_empty() {
            return Err(missing);
        }
        if self.talking() || self.player.playing() {
            return Err("Сейчас идёт разговор — дождитесь окончания".into());
        }
        if profile.engine == "gemini" {
            let keys = crate::gemini_pool::effective_keys(&settings.gemini_keys, &settings.gemini_key);
            let models = crate::gemini_pool::selected_live_models(&profile);
            let now = crate::gemini_pool::now_unix();
            if self.gemini_pool.candidates(&keys, &settings.gemini_key, &models, now).is_empty() {
                let tz = self.store.timezone();
                let f = self.gemini_pool.all_exhausted_failure(&keys, &models, now, &tz);
                return Err(format!("{}. {}", f.detail, f.action));
            }
        }
        let directory = self.data.join("wake-replies");
        let pending: Vec<(&'static str, std::path::PathBuf)> = PHRASES
            .iter()
            .filter_map(|&phrase| {
                let path = directory.join(reply_name(&profile, phrase));
                let ok = voice_preview::Sample::read(&path).is_some_and(|s| short_enough(&s));
                (!ok).then_some((phrase, path))
            })
            .collect();
        if pending.is_empty() {
            return Ok(self.wake_reply_status_for(&profile.id));
        }
        if self
            .wake_replies
            .running
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::Relaxed)
            .is_err()
        {
            return Err("Генерация откликов уже идёт".into());
        }

        let gen_id = self.wake_replies.generation.fetch_add(1, Ordering::SeqCst) + 1;
        let id_key = identity_key(&profile);
        let initial_ready = PHRASES.len().saturating_sub(pending.len());
        {
            let mut st = self.wake_replies.state.lock().unwrap();
            st.error.clear();
            st.error_code.clear();
            st.done = initial_ready;
            st.total = PHRASES.len();
            st.identity = id_key.clone();
        }

        let engine = self.clone();
        let profile_id = profile.id.clone();
        let status_id = profile.id.clone();
        std::thread::Builder::new()
            .name("wake-reply-gen".into())
            .stack_size(512 * 1024)
            .spawn(move || {
                struct RunGuard<'a>(&'a Engine);
                impl Drop for RunGuard<'_> {
                    fn drop(&mut self) {
                        self.0.wake_replies.running.store(false, Ordering::Release);
                    }
                }
                let _guard = RunGuard(&engine);
                let cancelled = || {
                    engine.wake_replies.generation.load(Ordering::SeqCst) != gen_id
                        || engine.talking()
                        || engine.player.playing()
                        || engine.store.with(|s| identity_key(&profile_by_id(s, &profile_id)) != id_key)
                };
                log::info!(
                    "Отклики на активацию: начинаю генерацию {} недостающих фраз (уже готово {initial_ready} из {}, движок={})",
                    pending.len(),
                    PHRASES.len(),
                    profile.engine
                );
                let res = engine.record_wake_replies(
                    settings,
                    &profile,
                    &directory,
                    &pending,
                    initial_ready,
                    &cancelled,
                );
                let now_ready = count_ready(&directory, &profile);
                let mut st = engine.wake_replies.state.lock().unwrap();
                st.done = now_ready;
                match res {
                    Ok(recorded) => {
                        st.error.clear();
                        st.error_code.clear();
                        log::info!(
                            "Отклики на активацию: готово {now_ready} из {} (добавлено {recorded})",
                            PHRASES.len()
                        );
                    }
                    Err((code, error)) if error == INTERRUPTED => {
                        st.error_code = code;
                        st.error = if now_ready > 0 {
                            format!("Генерация остановлена. Уже готово {now_ready} из {} фраз — они работают.", PHRASES.len())
                        } else {
                            "Генерация остановлена.".into()
                        };
                        log::info!("Отклики на активацию: генерация остановлена (готово {now_ready}/{})", PHRASES.len());
                    }
                    Err((code, error)) => {
                        st.error_code = code;
                        st.error = if now_ready > 0 {
                            format!("Остановлено на {now_ready} из {}: {error}. Уже готовые {now_ready} фраз сохранены и работают.", PHRASES.len())
                        } else {
                            format!("Не удалось сгенерировать отклики: {error}")
                        };
                        log::warn!("Отклики на активацию: остановил генерацию на {now_ready}/{}: {error}", PHRASES.len());
                    }
                }
            })
            .map_err(|e| format!("не запустить поток генерации: {e}"))?;

        Ok(self.wake_reply_status_for(&status_id))
    }

    pub fn cancel_wake_reply_generation(&self) {
        self.wake_replies.generation.fetch_add(1, Ordering::SeqCst);
    }

    pub fn clear_wake_reply_cache(&self, profile_id: &str) -> usize {
        self.cancel_wake_reply_generation();
        let profile = self.store.with(|s| profile_by_id(s, profile_id));
        let dir = self.data.join("wake-replies");
        let mut removed = 0;
        for &phrase in PHRASES {
            let path = dir.join(reply_name(&profile, phrase));
            if fs::remove_file(path).is_ok() {
                removed += 1;
            }
        }
        let mut st = self.wake_replies.state.lock().unwrap();
        st.error.clear();
        st.error_code.clear();
        st.done = 0;
        removed
    }

    fn open_wake_reply_session(
        &self,
        settings: &Settings,
        profile: &Profile,
        cancelled: &impl Fn() -> bool,
    ) -> Result<(Arc<dyn Session>, std::sync::mpsc::Receiver<Vec<i16>>), (String, String)> {
        if cancelled() {
            return Err(("cancelled".into(), INTERRUPTED.into()));
        }
        let session = self.wake_reply_session(settings.clone(), profile.clone());
        let ready = session.ready(Duration::from_secs(12));
        if cancelled() {
            session.close();
            return Err(("cancelled".into(), INTERRUPTED.into()));
        }
        if let Err(err) = ready {
            let code = session
                .last_failure()
                .map(|f| f.code().to_string())
                .unwrap_or_else(|| "connect".into());
            session.close();
            return Err((code, err));
        }
        match session.take_audio() {
            Some(output) => Ok((session, output)),
            None => {
                session.close();
                Err(("audio".into(), "Голосовой движок не открыл аудио".into()))
            }
        }
    }

    fn record_wake_replies(
        &self,
        settings: Settings,
        profile: &Profile,
        directory: &Path,
        pending: &[(&str, std::path::PathBuf)],
        initial_ready: usize,
        cancelled: &impl Fn() -> bool,
    ) -> Result<usize, (String, String)> {
        fs::create_dir_all(directory).map_err(|error| ("io".into(), error.to_string()))?;
        let (mut session, mut output) =
            self.open_wake_reply_session(&settings, profile, cancelled)?;
        let mut recorded = 0usize;
        let mut skipped = 0usize;
        let mut consecutive_timeouts = 0usize;
        let mut last_skip_err = String::new();
        // Бесплатный ElevenLabs держит один ответ на разговор: следующую фразу в ту же сессию
        // он отклоняет («Conversation already has an active response»). Поэтому каждая фраза — в
        // своей сессии, а предыдущую закрываем и даём серверу её отпустить.
        let fresh_session = profile.engine.starts_with("eleven");
        let pacing = if profile.engine == "gemini" {
            Duration::from_millis(750)
        } else if fresh_session {
            Duration::from_millis(900)
        } else {
            Duration::from_millis(150)
        };
        let wait = |d: Duration| -> Result<(), (String, String)> {
            let wait_until = Instant::now() + d;
            while Instant::now() < wait_until {
                if cancelled() {
                    return Err(("cancelled".into(), INTERRUPTED.into()));
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Ok(())
        };
        let mut retried = false;
        let mut reopen = false; // сессия уже закрыта, перед фразой открыть новую
        let result = (|| {
            let mut idx = 0usize;
            while idx < pending.len() {
                let (phrase, path) = &pending[idx];
                if idx > 0 && !reopen {
                    if fresh_session {
                        session.close();
                        reopen = true;
                    }
                    wait(pacing)?;
                }
                if reopen {
                    (session, output) = self.open_wake_reply_session(&settings, profile, cancelled)?;
                    reopen = false;
                }
                let sample = match voice_preview::capture_phrase(
                    &*session,
                    &output,
                    phrase,
                    Duration::from_secs(10),
                    cancelled,
                    false,
                ) {
                    Ok(s) => s,
                    Err(err) => {
                        if err == INTERRUPTED || cancelled() {
                            return Err(("cancelled".into(), INTERRUPTED.into()));
                        }
                        if let Some(failure) = session.last_failure() {
                            let busy = failure.detail.contains("already has an active response");
                            if busy && !retried {
                                log::info!("Отклики на активацию: сервер ещё занят прошлой фразой, повторяю «{phrase}»");
                                retried = true;
                                session.close();
                                wait(Duration::from_millis(2500))?;
                                reopen = true;
                                continue;
                            }
                            return Err((failure.code().to_string(), failure.detail));
                        }
                        consecutive_timeouts += 1;
                        skipped += 1;
                        last_skip_err = err.clone();
                        log::warn!(
                            "Отклики на активацию: фраза «{phrase}» не озвучена ({err}), пропускаю"
                        );
                        session.close();
                        if consecutive_timeouts >= 3 {
                            return Err(("generate".into(), err));
                        }
                        reopen = idx + 1 < pending.len();
                        idx += 1;
                        continue;
                    }
                };
                consecutive_timeouts = 0;
                retried = false;
                if short_enough(&sample) {
                    recorded += 1;
                    crate::settings::write_atomic(path, &sample.encode(), 0o600)
                        .map_err(|error| ("io".into(), error.to_string()))?;
                    voice_preview::prune(directory, path, CACHE_BUDGET);
                    let mut st = self.wake_replies.state.lock().unwrap();
                    st.done = initial_ready + recorded;
                } else {
                    let duration_ms = sample.pcm.len() as u128 * 1000 / sample.rate as u128;
                    log::warn!(
                        "Отклики на активацию: фраза «{phrase}» длиннее порога ({duration_ms} мс > {} мс), пропускаю",
                        MAX_REPLY.as_millis()
                    );
                }
                idx += 1;
            }
            if recorded == 0 && skipped > 0 {
                return Err(("generate".into(), last_skip_err));
            }
            Ok(recorded)
        })();
        session.close();
        result
    }

    pub(super) fn cached_wake_reply(&self, profile: &Profile) -> Option<voice_preview::Sample> {
        let directory = self.data.join("wake-replies");
        let start = self.wake_reply_sequence.fetch_add(1, Ordering::Relaxed) as usize;
        (0..PHRASES.len()).find_map(|offset| {
            let path = directory.join(reply_name(
                profile,
                PHRASES[start.wrapping_add(offset) % PHRASES.len()],
            ));
            voice_preview::Sample::read(&path).filter(short_enough)
        })
    }

    /// Чем откликнуться на слово: звуком Алисы (всегда есть) или фразой из кеша голоса.
    pub(super) fn wake_cue(&self, settings: &Settings, profile: &Profile) -> Option<WakeCue> {
        if settings.wake_reply_sound == "alice" {
            return Some(WakeCue::Alice);
        }
        self.cached_wake_reply(profile).map(WakeCue::Voice)
    }

    pub(super) fn play_wake_cue(&self, cue: &WakeCue, engine: &str, opening_at: Instant) {
        match cue {
            WakeCue::Voice(sample) => self.play_wake_reply(sample, engine, opening_at),
            WakeCue::Alice => {
                let sound = crate::sounds::load(crate::sounds::Sound::SpotterStart, crate::sounds::NATIVE_RATE);
                if self.player.start(sound.rate).is_err() {
                    return;
                }
                self.player.set_direct(sound.native);
                self.leds.set(Mode::Listening);
                if self.player.write(trim_lead(&sound.pcm, sound.rate)).is_ok() {
                    log::info!("Отклик на активацию звуком Алисы за {:.2} с", opening_at.elapsed().as_secs_f64());
                    self.player.finish(MAX_REPLY + Duration::from_millis(200));
                } else {
                    self.player.stop(true);
                }
            }
        }
    }

    pub(super) fn play_wake_reply(&self, sample: &voice_preview::Sample, engine: &str, opening_at: Instant) {
        if self.player.start(sample.rate).is_err() {
            return;
        }
        self.player.set_boost(sample.boost * 0.65);
        self.leds.set(Mode::Listening);
        if self.player.write(trim_lead(&sample.pcm, sample.rate)).is_ok() {
            log::info!("Отклик на активацию из кеша ({engine}) за {:.2} с", opening_at.elapsed().as_secs_f64());
            self.player.finish(MAX_REPLY + Duration::from_millis(200));
        } else {
            self.player.stop(true);
        }
    }
}

/// Голоса моделей начинают запись с тишины (до 0.3 с): отрезаем её, оставляя 10 мс до звука.
fn trim_lead(pcm: &[i16], rate: usize) -> &[i16] {
    let peak = pcm.iter().map(|v| v.unsigned_abs()).max().unwrap_or(0);
    let threshold = (peak / 20).max(300);
    match pcm.iter().position(|v| v.unsigned_abs() > threshold) {
        Some(at) => &pcm[at.saturating_sub(rate / 100)..],
        None => pcm,
    }
}

fn short_enough(sample: &voice_preview::Sample) -> bool {
    sample.pcm.len() as u128 * 1000 <= sample.rate as u128 * MAX_REPLY.as_millis()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wake_replies_are_separate_for_each_voice_and_model_and_stable_across_versions() {
        assert!((10..=15).contains(&PHRASES.len()));
        let mut profile = Profile {
            engine: "gemini".into(),
            voice: "Kore".into(),
            live_model: "gemini-3.8-live".into(),
            ..Default::default()
        };
        let original = reply_name(&profile, PHRASES[0]);
        // Стабильное имя не зависит от crate::version(), поэтому отличается от sample_name с версией.
        assert_ne!(original, voice_preview::sample_name(&profile, &format!("wake-reply/v1/{}", PHRASES[0])));
        assert_ne!(reply_name(&profile, PHRASES[1]), original);
        profile.voice = "Fenrir".into();
        assert_ne!(reply_name(&profile, PHRASES[0]), original);
        profile.voice = "Kore".into();
        // Для Gemini отклики переиспользуются при переключении на запасную модель.
        profile.live_model = "gemini-2.5-flash-native-audio-preview-12-2025".into();
        assert_eq!(reply_name(&profile, PHRASES[0]), original);
    }

    #[test]
    fn reply_starts_without_leading_silence() {
        let mut pcm = vec![0i16; 4800]; // 200 мс тишины при 24 кГц
        pcm.extend([5000, -5000, 4000]);
        let trimmed = trim_lead(&pcm, 24_000);
        assert_eq!(trimmed.len(), 240 + 3); // 10 мс до звука
        assert_eq!(trim_lead(&[0, 0, 0], 24_000).len(), 3);
    }

    #[test]
    fn phrases_order_and_short_enough_bounds() {
        assert_eq!(PHRASES.len(), 12);
        assert_eq!(PHRASES[0], "Слушаю.");
        assert_eq!(PHRASES[PHRASES.len() - 1], "М?");

        let ok_sample = voice_preview::Sample {
            rate: 16_000,
            boost: 1.0,
            pcm: vec![0; 16_000 * 11 / 10], // 1100 ms
        };
        assert!(short_enough(&ok_sample));

        let too_long = voice_preview::Sample {
            rate: 16_000,
            boost: 1.0,
            pcm: vec![0; 16_000 * 16 / 10], // 1600 ms
        };
        assert!(!short_enough(&too_long));
    }
}
