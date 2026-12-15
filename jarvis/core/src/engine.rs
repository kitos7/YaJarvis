//! Главный цикл: микрофон → слово «Джарвис» → разговор с моделью → динамик. Алиса имеет приоритет:
//! позвали её — Джарвис сразу замолкает и закрывает разговор.

#[path = "plugin_wake.rs"]
mod plugin_wake;

use crate::{
    alice,
    audio::{Mic, Player},
    chatgpt, fastcmd,
    journal::Journal,
    led::{Leds, Mode},
    plugins::Host,
    rules,
    session::Session,
    settings::{Profile, Settings, Store},
    tools::Tools,
    wake::{Detector, Listener},
};
use std::{
    collections::VecDeque,
    path::PathBuf,
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
        mpsc::RecvTimeoutError,
    },
    time::{Duration, Instant},
};

const RATE: usize = 16000;
/// Фразы, которые Vosk ловит после «Джарвис» и без сценария: их выполняет быстрый путь умного дома.
const BUILTIN_PHRASES: &[&str] = &["включи свет", "выключи свет", "включи весь свет", "выключи весь свет"];
pub(crate) const INTERRUPTED: &str = "озвучку прервали";
#[path="text.rs"]
mod text;
#[path="voice_preview.rs"]
pub(crate) mod voice_preview;
#[path="wake_reply.rs"]
mod wake_reply;

#[derive(Clone)]
struct PendingWake {
    source: String,
    phrase: String,
    prob: f32,
    profile_id: Option<String>,
}

#[derive(Default)]
struct St {
    live: Option<Arc<dyn Session>>,
    busy: bool,
    holding: bool,   // разговора с моделью ещё нет — звук с момента слова копится в hold
    hold: Vec<i16>,  // уйдёт модели целиком, когда разговор откроется
    phrase_claimed: bool,
    aborted: bool,   // «Стоп» или «Алиса», пока разговор ещё не открыт
    ring: VecDeque<i16>,  // последние ~3 с микрофона: само слово и начало фразы
    last_wake: Option<Instant>,
    last_loud: Option<Instant>,
    pending_wake: Option<PendingWake>,
    dialog_profile_id: Option<String>,
    echo: EchoWindow,
    input_at: Option<Instant>,
    playback_started_at: Option<Instant>,
    playback_ends_at: Option<Instant>,
    end_reason: Option<&'static str>,
}

/// Сколько глушить микрофон после конца фразы: звук отстаёт от записи в плеер на канал к aplay
/// (до ~0,7 с при потоке быстрее реального времени) и буфер dmix (160 мс). С 0,45 с хвост фразы
/// звучал уже в открытый микрофон, и модель (ElevenLabs, Gemini) обрывала себя. Громкий голос
/// хозяина в это время пропускает шлюз перебивания.
const ECHO_TAIL: Duration = Duration::from_millis(800);
const INTERRUPT_ECHO_TAIL: Duration = Duration::from_millis(220);
const WAKE_INTERRUPT_AEC_GRACE: Duration = Duration::from_millis(550);
const WAKE_INTERRUPT_MIN_PROB: f32 = 0.88;
const MAX_SILENT_SESSION: Duration = Duration::from_secs(45);
const MAX_UNANSWERED_WAKE: Duration = Duration::from_secs(15);

fn session_stuck_silent(
    by_word: bool,
    answered: bool,
    speaking: bool,
    delegations: i32,
    user_turns: usize,
    since_ready: Duration,
    since_last_voice: Option<Duration>,
) -> bool {
    if speaking || delegations > 0 {
        return false;
    }
    if by_word && !answered && user_turns == 0 && since_ready >= MAX_UNANSWERED_WAKE {
        return true;
    }
    since_last_voice.unwrap_or(since_ready) >= MAX_SILENT_SESSION
}

/// Перебивать ответ словом активации только когда колонка реально говорит, после окна сходимости VQE AEC
/// на начале фразы и с повышенным порогом уверенности (чтобы остаточное эхо первого слова не обрывало ответ).
fn should_wake_interrupt(
    enabled: bool,
    playing: bool,
    recent_wake: bool,
    playback_started_at: Option<Instant>,
    wake_prob: f32,
    now: Instant,
) -> bool {
    if !enabled || !playing || recent_wake {
        return false;
    }
    if playback_started_at.is_some_and(|t| now.saturating_duration_since(t) < WAKE_INTERRUPT_AEC_GRACE) {
        return false;
    }
    wake_prob >= WAKE_INTERRUPT_MIN_PROB
}

fn samples_to_ms(samples: u64) -> u64 {
    samples * 1000 / RATE as u64
}

/// Диагностические счётчики передачи начального аудиобуфера в голосовую сессию (без PCM и текста).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct InitialAudioStats {
    pub preroll_samples: usize,
    pub preroll_fed_samples: usize,
    pub hold_samples: usize,
    pub fed_samples: usize,
    pub dropped_preroll_samples: usize,
    pub dropped_hold_samples: usize,
    pub has_wake_reply: bool,
    pub heard_input: bool,
    pub aborted: bool,
}

impl InitialAudioStats {
    fn to_json(self) -> serde_json::Value {
        serde_json::json!({
            "preroll_samples": self.preroll_samples,
            "preroll_ms": samples_to_ms(self.preroll_samples as u64),
            "preroll_fed_samples": self.preroll_fed_samples,
            "preroll_fed_ms": samples_to_ms(self.preroll_fed_samples as u64),
            "hold_samples": self.hold_samples,
            "hold_ms": samples_to_ms(self.hold_samples as u64),
            "fed_samples": self.fed_samples,
            "fed_ms": samples_to_ms(self.fed_samples as u64),
            "dropped_preroll_samples": self.dropped_preroll_samples,
            "dropped_preroll_ms": samples_to_ms(self.dropped_preroll_samples as u64),
            "dropped_hold_samples": self.dropped_hold_samples,
            "dropped_hold_ms": samples_to_ms(self.dropped_hold_samples as u64),
            "has_wake_reply": self.has_wake_reply,
            "heard_input": self.heard_input,
            "aborted": self.aborted,
        })
    }
}

#[derive(Default)]
struct InitialAudioDiag {
    activations: u64,
    with_wake_reply: u64,
    without_wake_reply: u64,
    aborted: u64,
    total_hold_samples: u64,
    total_fed_samples: u64,
    total_dropped_preroll_samples: u64,
    total_dropped_hold_samples: u64,
    last: Option<InitialAudioStats>,
}

impl InitialAudioDiag {
    fn record(&mut self, stats: InitialAudioStats) {
        self.activations = self.activations.saturating_add(1);
        if stats.aborted {
            self.aborted = self.aborted.saturating_add(1);
        } else if stats.has_wake_reply {
            self.with_wake_reply = self.with_wake_reply.saturating_add(1);
        } else {
            self.without_wake_reply = self.without_wake_reply.saturating_add(1);
        }
        self.total_hold_samples = self.total_hold_samples.saturating_add(stats.hold_samples as u64);
        self.total_fed_samples = self.total_fed_samples.saturating_add(stats.fed_samples as u64);
        self.total_dropped_preroll_samples = self
            .total_dropped_preroll_samples
            .saturating_add(stats.dropped_preroll_samples as u64);
        self.total_dropped_hold_samples = self
            .total_dropped_hold_samples
            .saturating_add(stats.dropped_hold_samples as u64);
        self.last = Some(stats);
    }

    fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "activations": self.activations,
            "with_wake_reply": self.with_wake_reply,
            "without_wake_reply": self.without_wake_reply,
            "aborted": self.aborted,
            "total_hold_ms": samples_to_ms(self.total_hold_samples),
            "total_fed_ms": samples_to_ms(self.total_fed_samples),
            "total_dropped_preroll_ms": samples_to_ms(self.total_dropped_preroll_samples),
            "total_dropped_hold_ms": samples_to_ms(self.total_dropped_hold_samples),
            "last": self.last.map(InitialAudioStats::to_json),
        })
    }
}

/// Атомарная передача накопленного после wake word аудио (`st.hold`) и (если нет локального отклика)
/// хвоста `preroll` в голосовую сессию строго до публикации `st.live`.
/// Гарантирует сохранение порядка кадров, отсутствие дублей и сохранность `st.hold` при наличии кеша.
fn handoff_initial_audio(
    st: &mut St,
    engine: &str,
    preroll: &[i16],
    opening_at: Instant,
    mic_boost_db: i64,
    has_candidate_reply: bool,
    session: &Arc<dyn Session>,
) -> (bool, InitialAudioStats) {
    let hold_samples = st.hold.len();
    if st.aborted {
        st.hold.clear();
        st.holding = false;
        let stats = InitialAudioStats {
            preroll_samples: preroll.len(),
            preroll_fed_samples: 0,
            hold_samples,
            fed_samples: 0,
            dropped_preroll_samples: preroll.len(),
            dropped_hold_samples: hold_samples,
            has_wake_reply: false,
            heard_input: false,
            aborted: true,
        };
        return (false, stats);
    }

    let heard_input = st.input_at.is_some_and(|at| at >= opening_at);
    let play_reply = has_candidate_reply && !heard_input;

    // Если играем локальный отклик («Да?», «Слушаю.»), не пересылаем старый preroll с самим
    // словом активации, но ВСЕ накопленные после активации кадры из st.hold обязательно отдаём модели.
    let preroll_slice: &[i16] = if play_reply {
        &[]
    } else {
        let before = match engine {
            "chatgpt" | "classic" => preroll.len().saturating_sub(RATE / 4),
            "gemini" => preroll.len().saturating_sub(RATE * 4 / 5),
            _ => 0,
        };
        &preroll[before..]
    };

    let mut first = Vec::with_capacity(preroll_slice.len() + st.hold.len());
    first.extend_from_slice(preroll_slice);
    first.extend_from_slice(&st.hold);

    if heard_input {
        session.dialog().heard_input(Instant::now());
    }
    if !first.is_empty() {
        session.feed(&boost(&first, mic_boost_db));
    }

    let stats = InitialAudioStats {
        preroll_samples: preroll.len(),
        preroll_fed_samples: preroll_slice.len(),
        hold_samples,
        fed_samples: first.len(),
        dropped_preroll_samples: preroll.len().saturating_sub(preroll_slice.len()),
        dropped_hold_samples: 0,
        has_wake_reply: play_reply,
        heard_input,
        aborted: false,
    };

    st.hold.clear();
    st.holding = false;
    st.live = Some(session.clone());
    (play_reply, stats)
}

/// Сколько тишины после слова активации значит «фразы не будет»: не ждём быстрых фраз Vosk.
const LOCAL_PHRASE_SILENCE: Duration = Duration::from_millis(700);

#[derive(Default)]
struct EchoWindow {
    queued_until: Option<Instant>,
    mute_until: Option<Instant>,
}

impl EchoWindow {
    fn played(&mut self, now: Instant, pcm: &[i16], rate: usize) {
        self.played_with_tail(now, pcm, rate, ECHO_TAIL);
    }

    fn played_with_tail(&mut self, now: Instant, pcm: &[i16], rate: usize, tail: Duration) {
        let start = self.queued_until.map_or(now, |end| end.max(now));
        let end = start + Duration::from_secs_f64(pcm.len() as f64 / rate as f64);
        self.queued_until = Some(end);
        if peak(pcm) > 100.0 {
            self.mute_until = Some(end + tail);
        }
    }

    fn muted(&self, now: Instant) -> bool {
        self.mute_until.is_some_and(|until| until > now)
    }

    fn stopped(&mut self, now: Instant) {
        self.stopped_with_tail(now, ECHO_TAIL);
    }

    fn stopped_with_tail(&mut self, now: Instant, tail: Duration) {
        self.queued_until = None;
        if self.muted(now) {
            self.mute_until = Some(now + tail);
        }
    }
}

struct AlarmRampInner {
    fade_in_s: u16,
    hw_ramp: bool,
    started: Mutex<Option<Instant>>,
    stop: Mutex<bool>,
    cv: Condvar,
}

pub struct AlarmRampHandle {
    inner: Arc<AlarmRampInner>,
}

impl AlarmRampHandle {
    pub fn mark_audio_started(&self) {
        let mut st = self.inner.started.lock().unwrap();
        if st.is_none() {
            *st = Some(Instant::now());
            self.inner.cv.notify_all();
        }
    }

    pub fn software_gain(&self) -> f64 {
        if self.inner.fade_in_s == 0 {
            return 1.0;
        }
        let Some(started) = *self.inner.started.lock().unwrap() else {
            return 0.0;
        };
        alarm_software_gain(
            started.elapsed().as_secs_f64(),
            self.inner.fade_in_s,
            self.inner.hw_ramp,
        )
    }

    pub fn hw_ramp(&self) -> bool {
        self.inner.hw_ramp
    }

    #[cfg(test)]
    pub(crate) fn for_test(fade_in_s: u16, hw_ramp: bool) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(AlarmRampInner {
                fade_in_s,
                hw_ramp,
                started: Mutex::new(Some(Instant::now())),
                stop: Mutex::new(false),
                cv: Condvar::new(),
            }),
        })
    }
}

pub struct AlarmRamp {
    inner: Arc<AlarmRampInner>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl AlarmRamp {
    pub fn start(timers: Arc<crate::timers::Timers>, target_volume: u8, fade_in_s: u16) -> Self {
        let hw_ramp = crate::speakervol::alarm_vol_begin(target_volume, fade_in_s);
        let inner = Arc::new(AlarmRampInner {
            fade_in_s,
            hw_ramp,
            started: Mutex::new(None),
            stop: Mutex::new(false),
            cv: Condvar::new(),
        });
        let thread = if hw_ramp && fade_in_s > 0 {
            let i = inner.clone();
            std::thread::Builder::new()
                .name("alarm-vol".into())
                .stack_size(128 * 1024)
                .spawn(move || {
                    loop {
                        let t0 = *i.started.lock().unwrap();
                        if let Some(t0) = t0 {
                            let elapsed = t0.elapsed().as_secs_f64();
                            crate::speakervol::alarm_vol_step(elapsed, i.fade_in_s);
                            if elapsed >= f64::from(i.fade_in_s) {
                                break;
                            }
                        }
                        let guard = i.stop.lock().unwrap();
                        if *guard || !timers.is_ringing() {
                            break;
                        }
                        let (guard, _) = i.cv.wait_timeout(guard, Duration::from_millis(200)).unwrap();
                        if *guard || !timers.is_ringing() {
                            break;
                        }
                    }
                })
                .ok()
        } else {
            None
        };
        Self { inner, thread }
    }

    pub fn handle(&self) -> Arc<AlarmRampHandle> {
        Arc::new(AlarmRampHandle {
            inner: self.inner.clone(),
        })
    }
}

impl Drop for AlarmRamp {
    fn drop(&mut self) {
        {
            let mut stop = self.inner.stop.lock().unwrap();
            *stop = true;
        }
        self.inner.cv.notify_all();
        if let Some(th) = self.thread.take() {
            let _ = th.join();
        }
        crate::speakervol::alarm_vol_end();
    }
}

#[derive(Clone)]
struct AlarmStreamState {
    provider_id: String,
    ramp: Arc<AlarmRampHandle>,
}

pub struct Engine {
    pub store: Store,
    pub host: Arc<Host>,
    pub proxy: Arc<crate::vpn::Proxy>,
    pub gemini_pool: Arc<crate::gemini_pool::GeminiPool>,
    pub mic: Arc<Mic>,
    pub player: Arc<Player>,
    pub leds: Arc<Leds>,
    pub journal: Arc<Journal>,
    pub tools: Arc<Tools>,
    pub music: Arc<crate::music::Music>,
    pub listener: Arc<Listener>,
    pub data: PathBuf,
    pub timers: Arc<crate::timers::Timers>,
    pub bio: Arc<crate::bio::BioStore>,
    pub raw_mic: Arc<crate::audio::RawMicBuf>,
    pub rt: tokio::runtime::Handle,
    st: Mutex<St>,
    reset_wake: AtomicBool,
    recording_word: AtomicBool,
    training_active: AtomicBool,
    training_until: Mutex<Option<Instant>>,
    speech_epoch: AtomicU64,
    speech_notify: tokio::sync::Notify,
    saying: AtomicBool,
    previews: voice_preview::Previews,
    wake_replies: wake_reply::WakeReplyManager,
    wake_reply_sequence: AtomicU64,
    cmds: std::sync::OnceLock<crate::cmdspot::CmdSpotter>,
    alice_wake: std::sync::OnceLock<crate::cmdspot::CmdSpotter>,
    yandex_wake: std::sync::OnceLock<crate::cmdspot::CmdSpotter>,
    /// Быстрые фразы-активаторы: сеанс Vosk после слова и кеш фраз из сценариев HA.
    phrase_spot: Mutex<Option<crate::phrasespot::Spot>>,
    phrases: crate::phrasespot::Phrases,
    last_error_notice: Mutex<Option<(String, Instant)>>,
    last_music_cmd: Mutex<Option<(&'static str, Instant)>>,
    error_speaking: AtomicBool,
    alarm_preview: AtomicBool,
    alarm_preview_provider: Mutex<Option<String>>,
    alarm_stream: Mutex<Option<AlarmStreamState>>,
    initial_audio: Mutex<InitialAudioDiag>,
    noise: Mutex<jarvis_dsp::audio::AmbientNoise>,
    smart_gain_bits: AtomicU64,
    input_bg_bits: AtomicU32,
}

fn same(a: &Arc<dyn Session>, b: &Arc<dyn Session>) -> bool {
    std::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b))
}

pub fn peak(pcm: &[i16]) -> f64 {
    pcm.iter().map(|v| v.unsigned_abs()).max().unwrap_or(0) as f64
}

pub fn loud(pcm: &[i16]) -> bool {
    pcm.iter().any(|&v| !(-600..=600).contains(&v))
}

const PLAYBACK_TAIL_GRACE: Duration = Duration::from_millis(250);

/// Шлюз перебивания: пока Джарвис говорит, в облако идёт живой микрофон только когда в комнате
/// заметно громче остатка его собственного голоса. Эхоподавление колонки убирает голос не до конца,
/// и Gemini, услышав этот остаток, обрывал сам себя.
#[derive(Default)]
struct BargeGate {
    /// Сглаженный уровень эха (RMS), пока шлюз закрыт; 0 — ещё не измерен.
    echo: f64,
    open_until: Option<Instant>,
    speaking_since: Option<Instant>,
    onset: Vec<i16>,
    onset_peak: f64,
    /// Для журнала: самый громкий кадр за ответ и сколько раз шлюз открывался.
    loudest: f64,
    opened: u32,
}

enum BargeFrame {
    Pending,
    Silence(usize),
    Live,
    Onset(Vec<i16>),
}

impl BargeFrame {
    fn feed(self, session: &dyn Session, input: &[i16], boost_db: i64) {
        let pcm = match &self {
            Self::Pending => return,
            Self::Silence(samples) => return feed_silence(session, *samples),
            Self::Live => input,
            Self::Onset(onset) => onset.as_slice(),
        };
        if boost_db > 0 {
            session.feed(&boost(pcm, boost_db));
        } else {
            session.feed(pcm);
        }
    }
}

fn feed_silence(session: &dyn Session, samples: usize) {
    static ZERO: [i16; RATE / 4] = [0; RATE / 4];
    if samples <= ZERO.len() {
        session.feed(&ZERO[..samples]);
    } else {
        session.feed(&vec![0; samples]);
    }
}

impl BargeGate {
    /// Во сколько раз голос хозяина должен быть громче эха (≈ +6 дБ).
    const RATIO: f64 = 2.0;
    /// Ниже этого RMS — не речь хозяина, а шум или тихое эхо.
    const MIN_RMS: f64 = 350.0;
    /// Первые миллисекунды ответа только меряем эхо: уровень ещё не известен.
    const LEARN: Duration = Duration::from_millis(300);
    /// Короткий всплеск остаточного эха не считается началом речи.
    const ONSET_SAMPLES: usize = RATE * 80 / 1000;
    /// Сколько держать шлюз открытым после громкого кадра: слова не рвутся на слоги.
    const HOLD: Duration = Duration::from_millis(850);

    fn rms(pcm: &[i16]) -> f64 {
        (pcm.iter().map(|v| f64::from(*v).powi(2)).sum::<f64>() / pcm.len().max(1) as f64).sqrt()
    }

    /// Джарвис замолчал: следующий ответ меряем заново.
    fn reset(&mut self) -> usize {
        let Some(since) = self.speaking_since else { return 0 };
        if since.elapsed() > Duration::from_secs(1) {
            log::info!(
                "перебивание: за ответ эхо ~{:.0}, громче всего {:.0}, порог {:.0}, открывался {} раз",
                self.echo,
                self.loudest,
                (self.echo * Self::RATIO).max(Self::MIN_RMS),
                self.opened
            );
        }
        let pending = self.onset.len();
        *self = Self::default();
        pending
    }

    /// Буфер короткого кандидата уходит целиком: речью при подтверждении или тишиной при отказе.
    fn filter(&mut self, pcm: &[i16], now: Instant) -> BargeFrame {
        let level = Self::rms(pcm);
        let since = *self.speaking_since.get_or_insert(now);
        let open = self.open_until.is_some_and(|until| now < until);
        let learning = now.duration_since(since) < Self::LEARN;
        let above_echo = level > (self.echo * Self::RATIO).max(Self::MIN_RMS);
        self.loudest = self.loudest.max(level);
        if open {
            if above_echo {
                self.open_until = Some(now + Self::HOLD);
            }
            return BargeFrame::Live;
        }
        if !learning && above_echo {
            self.onset.extend_from_slice(pcm);
            self.onset_peak = self.onset_peak.max(level);
            if self.onset.len() < Self::ONSET_SAMPLES {
                return BargeFrame::Pending;
            }
            self.opened += 1;
            self.onset_peak = 0.0;
            log::info!("перебивание: голос поверх ответа (уровень {level:.0}, эхо {:.0})", self.echo);
            self.open_until = Some(now + Self::HOLD);
            return BargeFrame::Onset(std::mem::take(&mut self.onset));
        }
        let suppressed = pcm.len() + self.onset.len();
        self.onset.clear();
        // Учитываем короткий всплеск в оценке эха, чтобы он не пробивал шлюз на каждом слоге.
        self.echo = self.echo.max(std::mem::take(&mut self.onset_peak) * 0.55);
        // Эхо меряем быстро вверх (громкая фраза ответа) и медленно вниз.
        self.echo = if self.echo == 0.0 {
            level
        } else if level > self.echo {
            self.echo * 0.7 + level * 0.3
        } else {
            self.echo * 0.97 + level * 0.03
        };
        BargeFrame::Silence(suppressed)
    }
}

/// Можно ли завершить фазу speaking: провайдер (например, Gemini Live) стримит длинный ответ
/// быстрее реального времени, поэтому тихий PCM-чанк не должен сбрасывать speaking и playback_ends_at,
/// пока в очереди aplay ещё есть непроизнесённый звук.
fn playback_drained(playback_ends_at: Option<Instant>, now: Instant) -> bool {
    playback_ends_at.is_none_or(|end| now >= end + PLAYBACK_TAIL_GRACE)
}

fn single_reply_drained(turn_complete: bool, since_voice: Option<Duration>) -> bool {
    match since_voice {
        Some(quiet) => quiet >= Duration::from_millis(if turn_complete { 300 } else { 750 }),
        None => turn_complete,
    }
}

pub(crate) struct InputActivity {
    background: f32,
    sustained: u32,
}

impl Default for InputActivity {
    fn default() -> Self {
        Self { background: 24.0, sustained: 0 }
    }
}

impl InputActivity {
    pub(crate) fn with_background(background: f32) -> Self {
        let bg = if background.is_finite() { background.max(4.0) } else { 24.0 };
        Self { background: bg, sustained: 0 }
    }

    pub(crate) fn background(&self) -> f32 {
        self.background
    }

    pub(crate) fn observe(&mut self, pcm: &[i16], listening: bool, boost_db: i64) -> bool {
        const SUSTAINED_NOISE_FRAMES: u32 = 200; // 4.0 с непрерывного фона без пауз (слово «Джарвис» ~0.7 с)
        let scale = if boost_db > 0 {
            10f32.powf(boost_db.min(24) as f32 / 20.0)
        } else {
            1.0
        };
        let min_level = (28.0 / scale).max(8.0);
        let min_sample = (75.0 / scale).max(20.0);
        let mut active = false;
        for frame in pcm.chunks(RATE / 50).filter(|frame| frame.len() >= RATE / 250) {
            let level = frame.iter().map(|v| u32::from(v.unsigned_abs())).sum::<u32>() as f32 / frame.len() as f32;
            let level_threshold = (self.background * 1.8).max(min_level);
            let sample_threshold = (self.background * 2.2).max(min_sample) as u16;
            let speech = level > level_threshold
                && frame.iter().filter(|v| v.unsigned_abs() > sample_threshold).count() >= frame.len() / 12;
            if !speech {
                self.sustained = 0;
                let rate = if level < self.background { 0.08 } else { 0.02 };
                let step = (level - self.background).clamp(-self.background, self.background.max(12.0));
                self.background = (self.background + step * rate).max(4.0);
            } else if !listening {
                // Не даём слову активации и короткой речи в комнате задирать фоновый порог,
                // но если шум держится непрерывно >4 с (вентилятор/вытяжка), плавно подстраиваемся.
                self.sustained = self.sustained.saturating_add(1);
                if self.sustained > SUSTAINED_NOISE_FRAMES {
                    let step = (level - self.background).clamp(0.0, self.background.max(20.0));
                    self.background += step * 0.02;
                }
            } else {
                self.sustained = 0;
            }
            active |= speech;
        }
        active
    }
}

/// Копия звука с усилением db (с ограничением по краям шкалы).
pub fn boost(pcm: &[i16], db: i64) -> Vec<i16> {
    if db <= 0 {
        return pcm.to_vec();
    }
    let k = 10f64.powf(db as f64 / 20.0);
    pcm.iter().map(|&v| (v as f64 * k).clamp(-32767.0, 32767.0) as i16).collect()
}

/// Отправить событие жизненного цикла диалога плагинам с правом `events`.
pub(crate) fn emit_dialog_event_for(host: &Host, kind: &str, profile: &Profile, extra: serde_json::Value) {
    let mut obj = serde_json::Map::new();
    obj.insert("type".into(), serde_json::json!(kind));
    obj.insert("ts".into(), serde_json::json!(jiff::Timestamp::now().as_millisecond()));
    obj.insert("profile".into(), serde_json::json!(profile.id));
    obj.insert(
        "engine".into(),
        serde_json::json!(if profile.is_classic() { "classic" } else { profile.engine.as_str() }),
    );
    if let serde_json::Value::Object(extra_map) = extra {
        for (k, v) in extra_map {
            obj.insert(k, v);
        }
    }
    host.emit_event(serde_json::Value::Object(obj));
}

struct DialogEvents<'a> {
    host: &'a Host,
    profile: &'a Profile,
    started: bool,
    speaking: bool,
    ended: bool,
}

impl<'a> DialogEvents<'a> {
    fn new(host: &'a Host, profile: &'a Profile) -> Self {
        Self { host, profile, started: false, speaking: false, ended: false }
    }

    fn listening(&mut self, source: &str, prob: Option<f32>) {
        if self.ended {
            return;
        }
        self.started = true;
        let mut extra = serde_json::Map::new();
        extra.insert("source".into(), serde_json::json!(source));
        if let Some(p) = prob {
            extra.insert("prob".into(), serde_json::json!((p * 100.0).round() / 100.0));
        }
        emit_dialog_event_for(self.host, "dialog.listening", self.profile, serde_json::Value::Object(extra));
    }

    fn thinking(&self, text: Option<&str>) {
        if self.ended {
            return;
        }
        let extra = match text.map(str::trim).filter(|t| !t.is_empty()) {
            Some(t) => serde_json::json!({"text": t}),
            None => serde_json::json!({}),
        };
        emit_dialog_event_for(self.host, "dialog.thinking", self.profile, extra);
    }

    fn speaking_start(&mut self) {
        if self.ended || self.speaking {
            return;
        }
        self.started = true;
        self.speaking = true;
        emit_dialog_event_for(self.host, "dialog.speaking_start", self.profile, serde_json::json!({}));
    }

    fn speaking_end(&mut self, interrupted: bool) {
        if !self.speaking {
            return;
        }
        self.speaking = false;
        emit_dialog_event_for(
            self.host,
            "dialog.speaking_end",
            self.profile,
            serde_json::json!({"interrupted": interrupted}),
        );
    }

    fn ended(&mut self, reason: &str) {
        if self.ended {
            return;
        }
        if self.speaking {
            self.speaking_end(reason != "idle" && reason != "command");
        }
        self.ended = true;
        if self.started {
            emit_dialog_event_for(
                self.host,
                "dialog.ended",
                self.profile,
                serde_json::json!({"reason": reason}),
            );
        }
    }
}

impl Drop for DialogEvents<'_> {
    fn drop(&mut self) {
        if self.started && !self.ended {
            self.ended("error");
        }
    }
}

fn short(e: &str) -> String {
    if e.chars().count() > 160 { format!("{}…", e.chars().take(160).collect::<String>()) } else { e.into() }
}

fn command_settled(schedule: fastcmd::AliceSchedule, is_stop: bool, since: Duration, quiet_for: Duration) -> bool {
    match schedule {
        fastcmd::AliceSchedule::None if is_stop => since >= Duration::from_millis(350),
        fastcmd::AliceSchedule::None => since >= Duration::from_millis(450)
            && (quiet_for >= Duration::from_millis(450) || since >= Duration::from_millis(1600)),
        fastcmd::AliceSchedule::Ready => since >= Duration::from_millis(750)
            && (quiet_for >= Duration::from_millis(550) || since >= Duration::from_millis(2200)),
        fastcmd::AliceSchedule::Pending => since >= Duration::from_millis(2200)
            && quiet_for >= Duration::from_millis(750),
    }
}

fn command_settled_ex(
    schedule: fastcmd::AliceSchedule,
    is_stop: bool,
    user_finalized: bool,
    since: Duration,
    quiet_for: Duration,
) -> bool {
    if user_finalized
        && schedule != fastcmd::AliceSchedule::Pending
        && (is_stop || quiet_for >= Duration::from_millis(350))
    {
        return true;
    }
    command_settled(schedule, is_stop, since, quiet_for)
}

const SAY_CACHE_BUDGET: u64 = 4 << 20;
const SAY_CACHE_MAX_CHARS: usize = 80;
const SAY_CACHE_MIN_MS: u128 = 150;
const SAY_CACHE_MAX_MS: u128 = 4800;
const SAY_CACHE_READ_MAX_MS: u128 = 5000;
const HA_PHRASE_CACHE_BUDGET: u64 = 12 << 20;
const HA_PHRASE_MAX_CHARS: usize = 300;
const HA_PHRASE_MAX_MS: u128 = 20_000;

fn say_cache_key_profile(profile: &Profile) -> Profile {
    let mut key = profile.clone();
    let effective_engine = if profile.is_classic() {
        profile.effective_tts_engine()
    } else {
        profile.engine.as_str()
    };
    if effective_engine == "gemini" {
        key.live_model = "gemini-live".into();
    }
    key
}

fn valid_say_sample(sample: &voice_preview::Sample, max_ms: u128) -> bool {
    if sample.rate == 0 || sample.pcm.is_empty() {
        return false;
    }
    let ms = sample.pcm.len() as u128 * 1000 / sample.rate as u128;
    (SAY_CACHE_MIN_MS..=max_ms).contains(&ms)
}

fn trim_recorded_say_pcm(pcm: &[i16], rate: usize) -> Vec<i16> {
    if rate == 0 || pcm.is_empty() {
        return Vec::new();
    }
    let frame = (rate / 50).max(1);
    let mut last_loud_end = 0usize;
    for (idx, chunk) in pcm.chunks(frame).enumerate() {
        if loud(chunk) {
            last_loud_end = (idx + 1) * frame;
        }
    }
    if last_loud_end == 0 {
        return Vec::new();
    }
    let keep = (last_loud_end + rate / 8).min(pcm.len());
    pcm[..keep].to_vec()
}

struct StaleAudioGate {
    opened_at: Instant,
    last_stale_loud: Option<Instant>,
    settled: bool,
}

impl StaleAudioGate {
    fn new(was_speaking: bool, saw_pre_loud: bool, now: Instant) -> Self {
        let active = was_speaking || saw_pre_loud;
        Self {
            opened_at: now,
            last_stale_loud: active.then_some(now),
            settled: !active,
        }
    }

    fn accept(&mut self, is_loud: bool, now: Instant) -> bool {
        if self.settled {
            return true;
        }
        let since_open = now.saturating_duration_since(self.opened_at);
        if since_open >= Duration::from_millis(1100) {
            self.settled = true;
            return true;
        }
        if since_open >= Duration::from_millis(220)
            && self
                .last_stale_loud
                .is_none_or(|t| now.saturating_duration_since(t) >= Duration::from_millis(180))
        {
            self.settled = true;
            return true;
        }
        if is_loud {
            self.last_stale_loud = Some(now);
        }
        false
    }
}

struct SayLedGuard<'a> {
    engine: &'a Engine,
    active: bool,
}

impl Drop for SayLedGuard<'_> {
    fn drop(&mut self) {
        self.engine.clear_say_leds(self.active);
    }
}

struct SayRxOpts {
    limit: Duration,
    retry_after: Duration,
    silence_done: Duration,
    lead_silence_ms: usize,
    was_speaking: bool,
    saw_pre_loud: bool,
    max_record_secs: usize,
}

fn lang_name(l: &str) -> &'static str {
    match l {
        "ru" => "русском",
        "en" => "английском",
        "uk" => "украинском",
        _ => "",
    }
}

/// Чего не хватает, чтобы говорить выбранным движком ("" — всё на месте).
pub fn key_missing(host: &Host, s: &Settings, engine: &str) -> String {
    let id = match engine {
        "" => return "Выберите голосовой движок в настройках ассистента".into(),
        "live" => "openai",
        "eleven_realtime" => "elevenlabs",
        id => id,
    };
    if host.provider(id).is_err() {
        return format!("Установите и включите плагин «{id}» в «Подключениях»");
    }
    match engine {
        "chatgpt" if !chatgpt::signed_in(&s.chatgpt) => "не выполнен вход в ChatGPT — войдите в «Подключениях»".into(),
        "chatgpt" => chatgpt::voice_limit().unwrap_or_default(),
        "live" | "openai" => if s.openai_key.is_empty(){"Добавьте ключ OpenAI в «Подключениях»".into()}else{String::new()},
        "gemini" => if s.gemini_key.is_empty() && s.gemini_keys.is_empty(){"Добавьте ключ Gemini в «Подключениях»".into()}else{String::new()},
        "grok" => if s.grok_key.is_empty(){"Добавьте ключ Grok в «Подключениях»".into()}else{String::new()},
        "elevenlabs"|"eleven_realtime"=>if s.elevenlabs_key.is_empty(){"Добавьте ключ ElevenLabs в «Подключениях»".into()}else{String::new()},
        other => format!("движок «{other}» ещё не перенесён в новое ядро — выберите ассистента на ChatGPT"),
    }
}

pub fn stt_missing(host: &Host, s: &Settings, p: &Profile) -> String {
    if !p.is_classic() {
        return key_missing(host, s, &p.engine);
    }
    match p.effective_stt_engine() {
        "openai" => key_missing(host, s, "openai"),
        "elevenlabs" => key_missing(host, s, "elevenlabs"),
        id => {
            if host.supports_stt(id) {
                String::new()
            } else {
                format!("Установите и включите плагин распознавания «{id}» в «Подключениях»")
            }
        }
    }
}

pub fn tts_missing(host: &Host, s: &Settings, p: &Profile) -> String {
    if !p.is_classic() {
        return key_missing(host, s, &p.engine);
    }
    match p.effective_tts_engine() {
        "none" => String::new(),
        "alice" if s.standalone_no_alice => "Для озвучки включите штатную Алису".into(),
        "alice" => String::new(),
        "openai" => key_missing(host, s, "openai"),
        "elevenlabs" => key_missing(host, s, "elevenlabs"),
        id => {
            if host.supports_tts(id) {
                String::new()
            } else {
                format!("Установите и включите плагин озвучки «{id}» в «Подключениях»")
            }
        }
    }
}

pub fn llm_missing(host: &Host, s: &Settings, p: &Profile) -> String {
    if !p.is_classic() {
        return key_missing(host, s, &p.engine);
    }
    match p.effective_llm_engine() {
        "local" => String::new(),
        "" => {
            let any = (host.provider("openai").is_ok() && !s.openai_key.is_empty())
                || (host.provider("gemini").is_ok() && (!s.gemini_key.is_empty() || !s.gemini_keys.is_empty()))
                || (host.provider("grok").is_ok() && !s.grok_key.is_empty())
                || (host.provider("chatgpt").is_ok() && chatgpt::signed_in(&s.chatgpt));
            if any {
                String::new()
            } else {
                "Добавьте API-ключ или войдите в ChatGPT в «Подключениях»".into()
            }
        }
        "chatgpt" => {
            if host.provider("chatgpt").is_err() {
                "Установите и включите плагин «chatgpt» в «Подключениях»".into()
            } else if !chatgpt::signed_in(&s.chatgpt) {
                "не выполнен вход в ChatGPT — войдите в «Подключениях»".into()
            } else {
                String::new()
            }
        }
        id @ ("openai" | "live" | "gemini" | "grok") => key_missing(host, s, id),
        id => {
            if host.supports_chat(id) {
                String::new()
            } else {
                format!("Включите текстовый плагин «{id}» в «Подключениях»")
            }
        }
    }
}

pub fn profile_missing(host: &Host, s: &Settings, p: &Profile) -> String {
    if !p.is_classic() {
        return key_missing(host, s, &p.engine);
    }
    for msg in [stt_missing(host, s, p), llm_missing(host, s, p), tts_missing(host, s, p)] {
        if !msg.is_empty() {
            return msg;
        }
    }
    String::new()
}

pub struct WakeRecording(Arc<Engine>);

impl Drop for WakeRecording {
    fn drop(&mut self) {
        self.0.reset_wake.store(true, Ordering::Release);
        self.0.recording_word.store(false, Ordering::Release);
    }
}

impl Engine {
    pub fn recording_word(self: &Arc<Self>) -> WakeRecording {
        self.recording_word.store(true, Ordering::Release);
        WakeRecording(self.clone())
    }

    pub fn set_background_training(&self, minutes: Option<u32>) {
        self.training_active.store(minutes.is_some(), Ordering::Release);
        *self.training_until.lock().unwrap() = minutes.map(|mins| Instant::now() + Duration::from_secs(u64::from(mins) * 60 + 1));
    }
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        rt: tokio::runtime::Handle,
        store: Store,
        host: Arc<Host>,
        proxy: Arc<crate::vpn::Proxy>,
        mic: Arc<Mic>,
        player: Arc<Player>,
        leds: Arc<Leds>,
        journal: Arc<Journal>,
        tools: Arc<Tools>,
        listener: Arc<Listener>,
        data: PathBuf,
        music: Arc<crate::music::Music>,
        timers: Arc<crate::timers::Timers>,
        bio: Arc<crate::bio::BioStore>,
        raw_mic: Arc<crate::audio::RawMicBuf>,
    ) -> Arc<Engine> {
        let gemini_pool = crate::gemini_pool::GeminiPool::load(data.join("gemini-quota.json"));
        Arc::new(Engine {
            store, host, proxy, gemini_pool, mic, player, leds, journal, tools, music, listener, data, timers, bio, raw_mic, rt,
            st: Mutex::default(), reset_wake: AtomicBool::new(false),
            recording_word: AtomicBool::new(false), training_active: AtomicBool::new(false), training_until: Mutex::new(None),
            speech_epoch: AtomicU64::new(0), speech_notify: tokio::sync::Notify::new(), saying: AtomicBool::new(false), previews: Default::default(),
            wake_replies: Default::default(), wake_reply_sequence: AtomicU64::new(0), cmds: Default::default(), alice_wake: Default::default(), yandex_wake: Default::default(),
            phrase_spot: Default::default(), phrases: Default::default(),
            last_error_notice: Mutex::default(), last_music_cmd: Mutex::default(), error_speaking: AtomicBool::new(false),
            alarm_preview: AtomicBool::new(false),
            alarm_preview_provider: Mutex::default(),
            alarm_stream: Mutex::default(),
            initial_audio: Mutex::default(),
            noise: Mutex::new(jarvis_dsp::audio::AmbientNoise::new()),
            smart_gain_bits: AtomicU64::new(1.0f64.to_bits()),
            input_bg_bits: AtomicU32::new(24.0f32.to_bits()),
        })
    }

    /// Коэффициент громкости ответа (SmartVolume), зафиксированный перед репликой.
    pub fn smart_gain(&self) -> f64 {
        f64::from_bits(self.smart_gain_bits.load(Ordering::Relaxed))
    }

    fn refresh_smart_gain(&self) {
        let enabled = self.store.with(|s| s.smart_volume && !s.is_night());
        let gain = if enabled {
            self.noise.lock().unwrap().gain_factor()
        } else {
            1.0
        };
        self.smart_gain_bits.store(gain.to_bits(), Ordering::Relaxed);
    }

    pub fn alarm_blocks_voice(&self) -> bool {
        self.timers
            .ringing_dismiss_mode()
            .is_some_and(|m| !m.allows_voice())
    }

    pub fn alarm_blocks_button(&self) -> bool {
        self.timers
            .ringing_dismiss_mode()
            .is_some_and(|m| !m.allows_button())
    }

    pub fn alarm_requires_button(&self) -> bool {
        self.alarm_blocks_voice()
    }

    pub fn is_alarm_streaming(&self) -> bool {
        self.alarm_stream.lock().unwrap().is_some()
    }

    pub fn is_alarm_previewing(&self) -> bool {
        self.alarm_preview.load(Ordering::Acquire)
    }

    pub fn alarm_music_volume(&self, configured_music_volume: i64) -> i64 {
        if self.is_alarm_streaming() {
            configured_music_volume.max(70)
        } else {
            configured_music_volume
        }
    }

    pub fn alarm_music_gain_scale(&self) -> f64 {
        let slot = self.alarm_stream.lock().unwrap();
        match *slot {
            Some(ref s) => s.ramp.software_gain(),
            None => 1.0,
        }
    }

    pub fn stop_alarm_stream(&self) {
        let prev = self.alarm_stream.lock().unwrap().take();
        if let Some(st) = prev {
            let music = self.music.clone();
            let host = self.host.clone();
            let pid = st.provider_id;
            self.rt.spawn(async move {
                let _ = music
                    .call_provider(&host, &pid, "stop", serde_json::Value::Null)
                    .await;
            });
        }
    }

    fn stop_alarm_stream_and_wait(&self, provider_id: &str) {
        self.stop_alarm_stream();
        let deadline = Instant::now() + Duration::from_millis(900);
        while Instant::now() < deadline {
            if self.music.active_provider_id().as_deref() != Some(provider_id)
                || !self.music.state().playing
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(30));
        }
    }

    /// Выключить звенящий таймер/будильник независимо от режима отключения (веб-панель).
    pub fn dismiss_timer_force(&self, reason: &str) -> bool {
        if !self.timers.dismiss() {
            return false;
        }
        self.stop_alarm_preview();
        self.stop_alarm_stream();
        self.player.interrupt_now();
        if !self.talking() {
            self.leds.set(Mode::Off);
        }
        log::info!("Джарвис: сигнал таймера выключен ({reason})");
        self.journal.note("таймер", reason, "Сигнал выключен.");
        true
    }

    /// Выключить звенящий таймер/будильник голосом (учитывает режим «Только кнопка»).
    pub fn dismiss_timer(&self, reason: &str) -> bool {
        if self.alarm_blocks_voice() {
            log::info!("Джарвис: будильник выключается только кнопкой паузы на колонке ({reason})");
            return false;
        }
        self.dismiss_timer_force(reason)
    }

    /// Выключить звенящий таймер/будильник физической кнопкой (учитывает режим «Только голос»).
    pub fn dismiss_timer_button(&self, reason: &str) -> bool {
        if self.alarm_blocks_button() {
            log::info!("Джарвис: будильник выключается только голосом ({reason})");
            return false;
        }
        self.dismiss_timer_force(reason)
    }

    /// Громкость колонки, на которой звучит напоминание (как у Алисы).
    pub const REMINDER_VOLUME: i64 = 7;

    /// Заранее озвучить текст напоминания голосом активного ассистента и положить в кеш.
    /// Ждём, пока закончится разговор: бесплатный ElevenLabs держит одну сессию за раз.
    pub fn prepare_reminder(&self, item: &crate::timers::Item) {
        let text = crate::timers::reminder_speech(&item.label);
        let deadline = Instant::now() + Duration::from_secs(600);
        while (self.talking() || self.player.playing()) && Instant::now() < deadline {
            if !self.timers.is_pending(&item.id) {
                return;
            }
            std::thread::sleep(Duration::from_millis(500));
        }
        std::thread::sleep(Duration::from_millis(800));
        if !self.timers.is_pending(&item.id) || self.talking() {
            return;
        }
        let profile = self.store.with(|s| s.active_profile());
        match self.synthesize_ha_phrase(&profile, &text, false, Duration::from_secs(15)) {
            Ok(true) => log::info!("напоминание: фраза «{text}» уже в кеше"),
            Ok(false) => log::info!("напоминание: фраза «{text}» озвучена заранее"),
            Err(e) => log::info!("напоминание: заранее озвучить не вышло ({e}), скажу в срок"),
        }
    }

    /// Пришло время напоминания: звук уведомления на громкости 7, затем сам текст. Дважды,
    /// если не сказали «стоп». Потом громкость возвращается как была.
    pub fn remind(&self, item: &crate::timers::Item) {
        while self.timers.is_ringing() && self.talking() {
            std::thread::sleep(Duration::from_millis(200));
        }
        if !self.timers.is_ringing() {
            return;
        }
        let text = crate::timers::reminder_speech(&item.label);
        let before = crate::speakervol::speaker_volume();
        let louder = before.is_some_and(|v| v != Self::REMINDER_VOLUME) || before.is_none();
        if louder {
            let _ = crate::speakervol::set_alice_volume(Self::REMINDER_VOLUME);
        }
        self.leds.set(Mode::Alarm);
        for round in 0..2 {
            if !self.timers.is_ringing() {
                break;
            }
            if round > 0 {
                for _ in 0..25 {
                    if !self.timers.is_ringing() || self.talking() {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(200));
                }
                if !self.timers.is_ringing() || self.talking() {
                    break;
                }
            }
            self.play_sound(crate::sounds::Sound::Notification);
            if !self.timers.is_ringing() {
                break;
            }
            if let Err(e) = self.say_aloud_with_profile(&text, Duration::from_secs(20), None, true) {
                log::info!("напоминание: не удалось сказать «{text}»: {e}");
                self.play_sound(crate::sounds::Sound::Timer);
            }
        }
        self.timers.dismiss();
        if louder
            && let Some(v) = before
            && crate::speakervol::speaker_volume() == Some(Self::REMINDER_VOLUME)
        {
            let _ = crate::speakervol::set_alice_volume(v);
        }
        if !self.talking() {
            self.leds.set(Mode::Off);
        }
    }

    /// Не содержащие речи счётчики передачи начального буфера (для диагностики issue #35).
    pub fn initial_audio_diag(&self) -> serde_json::Value {
        self.initial_audio.lock().unwrap().to_json()
    }

    pub fn offline_commands_available(&self) -> bool {
        self.cmds.get().is_some()
    }

    pub fn alice_wake_available(&self) -> bool {
        self.alice_wake.get().is_some()
    }

    pub fn yandex_wake_available(&self) -> bool {
        self.yandex_wake.get().is_some()
    }

    /// Слушать микрофон в своём потоке: слово, звук в разговор, перебивание.
    pub fn run(self: &Arc<Self>, mut det: Detector) {
        let w = Arc::downgrade(self);
        if let Some(c) = crate::cmdspot::CmdSpotter::new(
            &self.data,
            Arc::new(move |p: String| {
                if let Some(e) = w.upgrade() {
                    e.on_command(&p);
                }
            }),
        ) {
            let _ = self.cmds.set(c);
        }
        if let Some(model) = crate::cmdspot::activation_model_dir_for("alisa") {
            let w = Arc::downgrade(self);
            if let Some(a) = crate::cmdspot::CmdSpotter::new_with_model(
                &self.data,
                model,
                Arc::new(move |_| {
                    if let Some(e) = w.upgrade() {
                        e.on_named_spotter_wake("alice", "алиса", "Алиса");
                    }
                }),
            ) {
                let _ = self.alice_wake.set(a);
            }
        }
        if let Some(model) = crate::cmdspot::activation_model_dir_for("yandex") {
            let w = Arc::downgrade(self);
            if let Some(y) = crate::cmdspot::CmdSpotter::new_with_model(
                &self.data,
                model,
                Arc::new(move |_| {
                    if let Some(e) = w.upgrade() {
                        e.on_named_spotter_wake("yandex", "яндекс", "Яндекс");
                    }
                }),
            ) {
                let _ = self.yandex_wake.set(y);
            }
        }
        {
            // фразы-активаторы держим свежими, чтобы первая же активация их знала
            let w = Arc::downgrade(self);
            std::thread::Builder::new()
                .name("phrases".into())
                .stack_size(128 * 1024)
                .spawn(move || {
                    if let Some(e) = w.upgrade()
                        && let Ok(v) = e.rt.block_on(e.tools.ha_local_phrases())
                    {
                        let phrases: Vec<String> = v.as_array().into_iter().flatten()
                            .flat_map(|row| row["phrases"].as_array().into_iter().flatten())
                            .filter_map(|s| s.as_str().map(str::to_string)).collect();
                        e.add_local_phrases(&phrases);
                        if !phrases.is_empty() && let Some(plugin) = e.phrase_plugin() {
                            e.rt.spawn(async move { let _ = plugin.call("status", serde_json::Value::Null).await; });
                        }
                    }
                    while let Some(e) = w.upgrade() {
                        e.refresh_phrases(false);
                        drop(e);
                        std::thread::sleep(Duration::from_secs(130));
                    }
                })
                .ok();
        }
        let w = Arc::downgrade(self);
        self.rt.spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(650)).await;
                let Some(e) = w.upgrade() else { break };
                let target = e.store.with(|s| {
                    if s.home_connected("homeassistant") { s.ha_sound_target.clone() } else { String::new() }
                });
                if target.is_empty() || e.talking() || e.player.playing() || e.host.provider("homeassistant").is_err() {
                    continue;
                }
                let generation = e.speech_generation();
                let Ok(sounds) = e.tools.ha_sounds(&target).await else { continue };
                for cue in sounds.as_array().into_iter().flatten().take(4) {
                    let Some(id) = cue["sound"].as_str().map(str::to_string) else { continue };
                    let volume = crate::sounds::scenario_volume(cue);
                    let speaker = e.clone();
                    match tokio::task::spawn_blocking(move || {
                        if generation != speaker.speech_generation() {
                            return Ok(());
                        }
                        speaker.play_scenario_sound(&id, volume)
                    }).await {
                        Ok(Err(err)) => log::info!("Home Assistant: звук сценария: {err}"),
                        _ => {}
                    }
                }
            }
        });
        let e = self.clone();
        let training = crate::training_io::AudioBatch::channel(&self.rt, self.host.clone());
        std::thread::Builder::new()
            .name("engine".into())
            .stack_size(512 * 1024)
            .spawn(move || {
                let (_, rx) = e.mic.subscribe(256);
                let mut batch = crate::training_io::AudioBatch::default();
                let mut activity = InputActivity::default();
                let mut gate = BargeGate::default();
                for raw in rx {
                    let training_enabled = e.host.wake_training();
                    if let Some(replacement)=e.listener.take_reload(&e.data,&e.store,training_enabled){det=replacement;}
                    let (live, busy, muted_input, input) = {
                        let mut st = e.st.lock().unwrap();
                        if st.ring.capacity() < 3 * RATE + RATE / 25 {
                            st.ring.reserve(3 * RATE + RATE / 25);
                        }
                        if raw.len() >= 3 * RATE {
                            st.ring.clear();
                            st.ring.extend(&raw[raw.len() - 3 * RATE..]);
                        } else {
                            let overflow = (st.ring.len() + raw.len()).saturating_sub(3 * RATE);
                            if overflow > 0 {
                                st.ring.drain(..overflow);
                            }
                            st.ring.extend(&raw[..]);
                        }
                        if loud(&raw) {
                            st.last_loud = Some(Instant::now());
                        }
                        if st.holding && st.live.is_none() && st.hold.len() < 20 * RATE {
                            st.hold.extend_from_slice(&raw);
                        }
                        // VQE использует петлю с выхода на динамик. Остаточное эхо проверяем ниже.
                        (st.live.clone(), st.busy, st.echo.muted(Instant::now()), raw.clone())
                    };
                    let boost_db = e.store.mic_boost_db();
                    let input_locked = live.as_ref().is_some_and(|session| session.dialog().followups_blocked());
                    let heard = !muted_input && !input_locked && activity.observe(&input, busy, boost_db);
                    e.input_bg_bits.store(activity.background().to_bits(), Ordering::Relaxed);
                    if heard {
                        let now = Instant::now();
                        e.st.lock().unwrap().input_at = Some(now);
                        if let Some(session) = &live {
                            session.dialog().heard_input(now);
                        }
                    }
                    if busy || live.is_some() {
                        e.leds.hear(peak(&raw) / 9000.0);
                    }
                    if let Some(c) = e.cmds.get() {
                        let offline_home = e.store.with(|s| s.offline_home_commands || s.standalone_no_alice);
                        if busy
                            || live.is_some()
                            || e.music_playing()
                            || e.music.paused_recently()
                            || (e.store.wake_enabled() && e.host.wake_access_active.load(Ordering::Acquire))
                            || offline_home
                            || e.timers.is_ringing()
                            || e.saying.load(Ordering::Relaxed)
                        {
                            let quiet_music = !busy && live.is_none() && e.music_playing();
                            match spot_feed_input(&raw, e.store.mic_gain_db(), quiet_music) {
                                Some(pcm) => c.feed(&pcm),
                                None => c.feed(&raw),
                            }
                        } else {
                            c.idle();
                        }
                    }
                    if e.reset_wake.swap(false, Ordering::Relaxed) {
                        det.reset();
                    }
                    let (want_alice_spotter, want_yandex_spotter) = e.store.with(|s| (
                        s.has_profile_wake("alice"),
                        s.has_profile_wake("yandex"),
                    ));
                    let enabled = e.store.wake_enabled() && !e.recording_word.load(Ordering::Acquire);
                    let want_local = enabled && crate::vqe_ctl::is_standalone_vqe();
                    if let Some(a) = e.alice_wake.get() {
                        if want_local && want_alice_spotter {
                            a.feed(&raw);
                        } else {
                            a.stop_now();
                        }
                    }
                    if let Some(y) = e.yandex_wake.get() {
                        if want_local && want_yandex_spotter {
                            y.feed(&raw);
                        } else {
                            y.stop_now();
                        }
                    }
                    let ready = e.listener.ready.load(Ordering::Relaxed);
                    let hit = if ready && enabled { det.feed(&raw) } else { None }; // поток признаков непрерывный, и во время разговора
                    let prob = det.last_prob();
                    e.listener.last_prob.store(prob.to_bits(), Ordering::Relaxed);
                    if training_enabled {
                        let collect = e.store.train_mode() && e.listener.is_default_phrase();
                        let background = if e.training_active.load(Ordering::Relaxed) {
                            let mut until = e.training_until.lock().unwrap();
                            match *until {
                                Some(t) if t > Instant::now() => true,
                                _ => {
                                    *until = None;
                                    e.training_active.store(false, Ordering::Release);
                                    false
                                }
                            }
                        } else {
                            false
                        };
                        let hit_default = hit.as_ref().is_some_and(|h| h.is_default);
                        let default_prob = det.default_prob();
                        let wake_id = (!busy && live.is_none() && hit_default)
                            .then(|| format!("w{}", crate::settings::rand_hex(6)));
                        if collect || background {
                            let limit = e.store.train_limit_mb();
                            let discard = busy || live.is_some() || e.saying.load(Ordering::Relaxed) || e.player.playing() || !ready || !enabled;
                            if let Some(frame) = batch.push(&raw, hit_default, wake_id.as_deref(), discard, default_prob, collect, limit) {
                                let _ = training.try_send(frame);
                            }
                        } else {
                            batch.reset();
                        }
                        if live.is_none() && !busy && let Some(h) = hit {
                            det.reset(); // хвост этого же слова не должен сработать ещё раз
                            e.begin_wake_profile(
                                "слово",
                                &h.phrase,
                                h.prob,
                                if h.is_default { wake_id } else { None },
                                h.profile_id,
                                None,
                            );
                            continue;
                        }
                    } else {
                        batch.reset();
                    }
                    {
                        let mut spot = e.phrase_spot.lock().unwrap();
                        if let Some(sp) = spot.as_ref()
                            && !sp.feed(&input)
                        {
                            *spot = None;
                        }
                    }
                    if let Some(live) = live {
                        let closing = live.dialog().close_after_reply_requested() || live.dialog().followups_blocked();
                        let frame = if !closing
                            && muted_input
                            && e.store.voice_barge_in()
                            && live.voice_barge_in()
                        {
                            gate.filter(&input, Instant::now())
                        } else {
                            let pending = gate.reset();
                            if muted_input || closing {
                                BargeFrame::Silence(pending + input.len())
                            } else {
                                if pending > 0 {
                                    feed_silence(&*live, pending);
                                }
                                BargeFrame::Live
                            }
                        };
                        frame.feed(&*live, &input, boost_db);
                        // «Джарвис» (или слово другого ассистента) во время разговора — замолкает, слушает или переключается
                        if let Some(h) = hit {
                            let now = Instant::now();
                            let (recent, playback_started_at, current_id) = {
                                let st = e.st.lock().unwrap();
                                (
                                    st.last_wake.is_some_and(|t| now.saturating_duration_since(t) < Duration::from_millis(2500)),
                                    st.playback_started_at,
                                    st.dialog_profile_id.clone(),
                                )
                            };
                            let target_id = h.profile_id.clone().unwrap_or_else(|| e.store.with(|s| s.active.clone()));
                            let wake_prob = h.prob;
                            if (current_id.as_deref() != Some(target_id.as_str()) || live.dialog().followups_blocked())
                                && !recent
                                && wake_prob >= WAKE_INTERRUPT_MIN_PROB
                            {
                                det.reset();
                                e.switch_live_dialog(&live, PendingWake {
                                    source: "слово".into(),
                                    phrase: h.phrase,
                                    prob: wake_prob,
                                    profile_id: Some(target_id),
                                });
                            } else if should_wake_interrupt(
                                e.store.wake_interrupt(),
                                e.player.playing(),
                                recent,
                                playback_started_at,
                                wake_prob,
                                now,
                            ) {
                                det.reset();
                                e.interrupt(&live, wake_prob);
                            } else if !e.player.playing() && !recent && wake_prob >= WAKE_INTERRUPT_MIN_PROB {
                                det.reset();
                                live.dialog().unmute();
                                live.dialog().touch();
                                e.leds.set(Mode::Listening);
                                e.leds.keep_alive();
                                log::info!("Джарвис: повторное слово «{}» в тихой сессии (уверенность {wake_prob:.2}) — слушаю", h.phrase);
                            }
                        }
                        continue;
                    }
                    gate.reset();
                    if busy {
                        continue;
                    }
                    if !muted_input && !e.player.playing() && !e.music_playing() && !e.timers.is_ringing() {
                        e.noise.lock().unwrap().observe(&raw);
                    }
                    if let Some(h) = hit {
                        det.reset(); // хвост этого же слова не должен сработать ещё раз
                        e.begin_wake_profile("слово", &h.phrase, h.prob, None, h.profile_id, None);
                    }
                }
            })
            .expect("поток движка");
        self.watch_alice();
    }

    /// Системное сообщение колонки: сразу локальный сигнал (без сети и ключей — подтверждение есть всегда),
    /// затем голосом. Озвучка голосом ассистента ещё не перенесена — пока говорит штатная Алиса.
    pub fn system_notice(&self, chime: &[i16], text: &str, alice_text: &str) {
        if self.player.start(RATE).is_ok() {
            let _ = self.player.write(&vec![0; RATE / 4]); // тракт просыпается
            let _ = self.player.write(chime);
            self.player.finish(Duration::from_secs(4));
        }
        log::info!("системное сообщение: {text}");
        if !alice_text.is_empty()
            && let Err(e) = alice::text(alice_text, false)
        {
            log::info!("системное сообщение: Алиса недоступна: {e}");
        }
    }

    /// Состояние из событий музыкального модуля: без запросов на каждом кадре микрофона.
    pub(crate) fn music_playing(&self) -> bool {
        self.music.playing()
    }

    fn is_plugin_word_free(&self, norm_word: &str) -> bool {
        if self
            .listener
            .phrases()
            .iter()
            .any(|p| fastcmd::norm_text(p) == norm_word)
        {
            return false;
        }
        let reserved = self.store.with(|s| {
            (norm_word == "алиса" && s.has_profile_wake("alice"))
                || (norm_word == "яндекс" && s.has_profile_wake("yandex"))
        });
        !reserved
    }

    pub(crate) fn plugin_word_available(&self, word: &str) -> bool {
        self.cmds.get().is_some_and(|spot| spot.recognizes(word) != Some(false))
            && classify_spot_command_with(word, false, false, false, false, true) == SpotAction::Ignore
            && self.is_plugin_word_free(&fastcmd::norm_text(word))
    }

    fn switch_live_dialog(&self, live: &Arc<dyn Session>, next: PendingWake) {
        log::info!(
            "Джарвис: переключение на другого ассистента («{}», уверенность {:.2})",
            next.phrase,
            next.prob
        );
        {
            let mut st = self.st.lock().unwrap();
            if st.live.as_ref().is_some_and(|l| same(l, live)) {
                st.pending_wake = Some(next);
                st.aborted = true;
                st.end_reason = Some("switch");
                st.live = None;
            } else {
                return;
            }
        }
        self.player.stop(true);
        live.dialog().mute();
        let sess = live.clone();
        self.rt.spawn_blocking(move || sess.close());
    }

    fn on_named_spotter_wake(self: &Arc<Self>, wake_key: &str, source: &str, phrase: &str) {
        if !self.store.wake_enabled() || self.recording_word.load(Ordering::Acquire) {
            return;
        }
        if !crate::vqe_ctl::is_standalone_vqe() {
            return;
        }
        let (allowed, target_profile_id, active_id) = self.store.with(|s| {
            (
                s.has_profile_wake(wake_key),
                s.profile_for_wake(wake_key).map(|p| p.id),
                s.active.clone(),
            )
        });
        if !allowed {
            return;
        }
        let (live, busy, recent, playback_started_at, current_id) = {
            let st = self.st.lock().unwrap();
            (
                st.live.clone(),
                st.busy,
                st.last_wake
                    .is_some_and(|t| t.elapsed() < Duration::from_millis(2500)),
                st.playback_started_at,
                st.dialog_profile_id.clone(),
            )
        };
        let wake_prob = 0.99;
        if let Some(live) = live {
            let resolved_target = target_profile_id.clone().unwrap_or(active_id);
            if (current_id.as_deref() != Some(resolved_target.as_str()) || live.dialog().followups_blocked()) && !recent {
                self.switch_live_dialog(
                    &live,
                    PendingWake {
                        source: source.into(),
                        phrase: phrase.into(),
                        prob: wake_prob,
                        profile_id: Some(resolved_target),
                    },
                );
            } else if should_wake_interrupt(
                self.store.wake_interrupt(),
                self.player.playing(),
                recent,
                playback_started_at,
                wake_prob,
                Instant::now(),
            ) {
                self.interrupt(&live, wake_prob);
            } else if !self.player.playing() && !recent {
                live.dialog().unmute();
                live.dialog().touch();
                self.leds.set(Mode::Listening);
                self.leds.keep_alive();
                log::info!("Джарвис: повторное слово «{phrase}» в тихой сессии — слушаю");
            }
            return;
        }
        if !busy {
            self.begin_wake_profile(source, phrase, wake_prob, None, target_profile_id, None);
        }
    }

    fn run_music_transport(self: &Arc<Self>, op: &'static str, phrase: &str, source: &str) {
        let me = self.clone();
        let phrase_owned = phrase.to_owned();
        let source_owned = source.to_owned();
        self.rt.spawn(async move {
            if let Err(e) = me.music.transport(&me.host, op, serde_json::Value::Null).await {
                log::warn!("команды: «{phrase_owned}» ({op}, {source_owned}): {e}");
                me.journal.note("музыка", &phrase_owned, &format!("Не получилось: {e}"));
            }
        });
    }

    /// Встроенный распознаватель услышал команду, пока Джарвис занят или звенит таймер/играет музыка.
    fn on_command(self: &Arc<Self>, phrase: &str) {
        if self.alarm_requires_button() {
            log::info!("команды: игнорирую «{phrase}» — будильник выключается только кнопкой паузы на колонке");
            return;
        }
        let talking = self.talking();
        log::info!(
            "команды: распознаватель услышал «{phrase}» (разговор={talking}, музыка={}, пауза={})",
            self.music_playing(),
            self.music.paused_recently()
        );
        let allow_home = self.store.with(|s| s.offline_home_commands || s.standalone_no_alice);
        match classify_spot_command_with(
            phrase,
            talking,
            self.timers.is_ringing(),
            self.music_playing(),
            self.music.paused_recently(),
            allow_home,
        ) {
            SpotAction::Ignore => {
                if !talking && !self.timers.is_ringing() && !self.saying.load(Ordering::Acquire)
                    && self.store.wake_enabled() && !self.recording_word.load(Ordering::Acquire)
                    && self.host.wake_access_active.load(Ordering::Acquire)
                {
                    let word = fastcmd::norm_text(phrase);
                    if self.is_plugin_word_free(&word)
                        && let Some(target) = self.host.wake_target(&word)
                    {
                        self.begin_wake("вызов плагина", 1.0, None, Some(target));
                        return;
                    }
                }
                if talking {
                    log::info!("Джарвис: распознаватель услышал «{phrase}» — не моя команда");
                }
            }
            SpotAction::StopAll => {
                self.stop_voice("голосовая команда «стоп»");
                self.journal.note("стоп", phrase, "");
            }
            SpotAction::DismissTimer => {
                self.dismiss_timer(phrase);
            }
            SpotAction::EndChat => {
                log::info!("Джарвис: «{phrase}» — разговор закрыт, музыка не тронута (встроенный распознаватель)");
                self.end_chat(&format!("сказали «{phrase}»"));
                self.journal.note("стоп", phrase, "");
            }
            SpotAction::StopSpeaking => {
                log::info!("Джарвис: «{phrase}» — стоп (встроенный распознаватель)");
                self.stop_voice(&format!("сказали «{phrase}»"));
                self.journal.note("стоп", phrase, "");
            }
            SpotAction::MusicTransport(op) => {
                if self.alarm_blocks_voice() && self.is_alarm_streaming() {
                    log::info!(
                        "команды: «{phrase}» ({op}) проигнорирована — будильник выключается только кнопкой"
                    );
                    return;
                }
                if !self.claim_voice_music_transport(op) {
                    log::info!("команды: «{phrase}» ({op}) уже выполнена — пропускаю дубль");
                    return;
                }
                log::info!("Джарвис: «{phrase}» — музыка: {op} (встроенный распознаватель)");
                if matches!(op, "like" | "dislike") {
                    let me = self.clone();
                    let phrase_owned = phrase.to_owned();
                    let args = if op == "like" {
                        serde_json::json!({"liked": true})
                    } else {
                        serde_json::Value::Null
                    };
                    self.rt.spawn(async move {
                        match me.music.transport(&me.host, op, args).await {
                            Ok(()) => {
                                let note = if op == "like" {
                                    "Поставил лайк."
                                } else {
                                    "Поставил дизлайк."
                                };
                                me.journal.note("музыка", &phrase_owned, note);
                                if !me.talking() {
                                    let sound = if op == "like" {
                                        crate::sounds::Sound::TurnOn
                                    } else {
                                        crate::sounds::Sound::TurnOff
                                    };
                                    let sound_me = me.clone();
                                    let _ = tokio::task::spawn_blocking(move || sound_me.play_sound(sound)).await;
                                }
                            }
                            Err(e) => {
                                log::warn!("команды: «{phrase_owned}» ({op}): {e}");
                                me.leds.flash_error();
                                me.journal.note("музыка", &phrase_owned, &format!("Не получилось: {e}"));
                                if !me.talking() {
                                    let sound_me = me.clone();
                                    let _ = tokio::task::spawn_blocking(move || {
                                        sound_me.play_sound(crate::sounds::Sound::Error)
                                    })
                                    .await;
                                }
                            }
                        }
                    });
                } else {
                    self.run_music_transport(op, phrase, "встроенный распознаватель");
                }
            }
            SpotAction::Bluetooth(on) => {
                // Только сразу после слова: иначе это может быть чужая речь или эхо ответа.
                let fresh = self.st.lock().unwrap().last_wake.is_some_and(|t| t.elapsed() < Duration::from_secs(5));
                if !fresh {
                    log::info!("Джарвис: распознаватель услышал «{phrase}» — не моя команда");
                    return;
                }
                log::info!("Джарвис: «{phrase}» — Bluetooth (встроенный распознаватель)");
                self.end_chat(&format!("сказали «{phrase}»"));
                let answer = if on {
                    match crate::bluetooth::enable_pairing(None) {
                        Ok(msg) => {
                            self.leds.flash_bluetooth();
                            msg
                        }
                        Err(e) => {
                            self.leds.flash_error();
                            format!("Bluetooth: {e}")
                        }
                    }
                } else {
                    crate::bluetooth::disable().unwrap_or_else(|e| format!("Bluetooth: {e}"))
                };
                self.journal.note("Bluetooth", phrase, &answer);
                // Сказать можно, когда закрывающийся разговор отпустит динамик.
                let me = self.clone();
                std::thread::spawn(move || {
                    for _ in 0..40 {
                        if !me.talking() {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(100));
                    }
                    me.say_text(&answer);
                });
            }
            SpotAction::SpeakerVolume(dir) => {
                // Во время активного ответа модели spotcmd (28 слов) иногда принимает «замолчи» за «громче/тише».
                let fresh_wake = self
                    .st
                    .lock()
                    .unwrap()
                    .last_wake
                    .is_some_and(|t| t.elapsed() < Duration::from_secs(3));
                if should_ignore_spot_volume(talking, self.player.playing(), fresh_wake) {
                    log::info!("команды: пропускаю «{phrase}» во время ответа модели (защита от ложного срабатывания на перебивании)");
                    return;
                }
                // колонка услышала — делаем, без проверок
                log::info!("Джарвис: «{phrase}» — громкость колонки (встроенный распознаватель)");
                crate::speakervol::note_step(dir);
                self.apply_volume_step(dir);
            }
            SpotAction::HomeCommand(cmd) => {
                if let Some(matched) = self.match_ha_phrase(cmd) {
                    self.on_phrase_hit(&matched, self.speech_epoch.load(Ordering::SeqCst), false);
                } else if let Some(r) = self.rt.block_on(self.tools.fast_smart_home(cmd)) {
                    log::info!("Джарвис: «{phrase}» → {}: {} (встроенный распознаватель)", r.route, r.answer);
                    self.journal.note(r.route, phrase, &r.answer);
                    if r.ok && r.silent {
                        self.iot_earcon(cmd, true);
                    } else if !r.ok {
                        self.leds.flash_error();
                        self.iot_earcon(cmd, false);
                    } else {
                        let silent_tts = self.store.with(|s| {
                            let p = s.active_profile();
                            p.is_classic() && p.effective_tts_engine() == "none"
                        });
                        if silent_tts {
                            self.iot_earcon(cmd, true);
                        } else {
                            self.say_text(&r.answer);
                        }
                    }
                }
            }
        }
    }

    /// Идёт ли разговор (или он открывается).
    pub fn talking(&self) -> bool {
        let st = self.st.lock().unwrap();
        st.busy || st.live.is_some() || self.saying.load(Ordering::Relaxed)
    }

    /// Идёт активный (не прерванный) разговор с моделью.
    pub fn actively_talking(&self) -> bool {
        let st = self.st.lock().unwrap();
        (st.busy && !st.aborted) || st.live.is_some()
    }

    /// Шаг громкости колонки голосом: через Алису, если она есть, иначе напрямую, со щелчком.
    fn apply_volume_step(&self, delta: i64) {
        if crate::speakervol::is_alice_available() {
            let next = (crate::speakervol::speaker_volume().unwrap_or(5) + delta).clamp(0, 10);
            crate::speakervol::voice_step(delta);
            self.leds.flash_volume(next);
        } else {
            self.volume_button_feedback(crate::speakervol::step_volume(delta));
        }
    }

    /// Приглушать ли музыку. Прерванный разговор (быстрая фраза, «стоп») музыку не держит,
    /// даже пока сессия ещё закрывается: громкость возвращается сразу после щелчка.
    pub fn ducks_music(&self) -> bool {
        let talking = {
            let st = self.st.lock().unwrap();
            !st.aborted && (st.busy || st.live.is_some())
        };
        talking || self.saying.load(Ordering::Relaxed) || self.player.playing()
    }

    /// Начать разговор (по слову, по кнопке в настройках).
    pub fn trigger(self: &Arc<Self>, source: &str, prob: f32) {
        self.trigger_with_wake(source, prob, None);
    }

    fn trigger_with_wake(self: &Arc<Self>, source: &str, prob: f32, wake_id: Option<String>) {
        self.begin_wake(source, prob, wake_id, None);
    }

    fn begin_wake(
        self: &Arc<Self>,
        source: &str,
        prob: f32,
        wake_id: Option<String>,
        target: Option<crate::plugins::wake_access::Target>,
    ) {
        let phrase = self.listener.phrase();
        self.begin_wake_profile(source, &phrase, prob, wake_id, None, target);
    }

    fn begin_wake_profile(
        self: &Arc<Self>,
        source: &str,
        wake_phrase: &str,
        prob: f32,
        wake_id: Option<String>,
        target_profile_id: Option<String>,
        target: Option<crate::plugins::wake_access::Target>,
    ) {
        if matches!(source, "слово" | "алиса" | "яндекс") && self.recording_word.load(Ordering::Acquire) {
            return;
        }
        if self.alarm_requires_button() {
            log::info!("Джарвис: активация «{source}» отклонена — будильник выключается только кнопкой паузы на колонке");
            return;
        }
        if self.dismiss_timer(source) { return; }
        let wake_phrase = if wake_phrase.trim().is_empty() {
            self.listener.phrase()
        } else {
            wake_phrase.to_owned()
        };
        let (resolved_profile_id, resolved_profile_name) = self.store.with(|s| {
            let p = target_profile_id
                .as_deref()
                .and_then(|id| s.profiles.iter().find(|p| p.id == id).cloned())
                .unwrap_or_else(|| s.active_profile());
            (p.id, p.name)
        });
        let (clip, wake_at) = {
            let mut st = self.st.lock().unwrap();
            if st.busy || st.last_wake.is_some_and(|t| t.elapsed() < Duration::from_millis(1500)) {
                return;
            }
            let now = Instant::now();
            st.busy = true;
            st.dialog_profile_id = Some(resolved_profile_id.clone());
            st.echo = EchoWindow::default();
            st.playback_started_at = None;
            st.playback_ends_at = None;
            st.end_reason = None;
            st.last_wake = Some(now);
            st.aborted = false;
            st.phrase_claimed = false;
            st.hold.clear();
            st.holding = true;
            (st.ring.make_contiguous().to_vec(), now)
        };
        self.store.set_dialog_profile(Some(resolved_profile_id.clone()));
        self.leds.configure(&self.store.led_for());
        self.refresh_smart_gain();
        crate::vqe_ctl::set_asr_mode(true);
        if let Some(vst) = crate::vqe_ctl::status()
            && let Some(deg) = vst.doa_deg
        {
            self.leds.set_doa(deg);
        }
        let by_word = matches!(source, "слово" | "алиса" | "яндекс");
        // хвост перед срабатыванием: фразу часто начинают говорить сразу за «Джарвис»
        let epoch = self.speech_epoch.fetch_add(1, Ordering::SeqCst) + 1;
        if by_word {
            self.start_phrase_spot(&clip[clip.len().saturating_sub(RATE / 4)..], epoch);
        }
        let raw_clip = if by_word { self.raw_mic.recent(clip.len()) } else { vec![] };
        // как у Алисы: услышал слово — сразу кольцо и разговор; проверка имени расшифровкой — по галочке
        let sure = source != "слово" || prob >= 0.9 || !self.store.with(|s| s.wake_check);
        if sure {
            self.leds.set(Mode::Listening);
        }
        self.cancel_wake_reply_generation();
        self.reset_wake.store(true, Ordering::Relaxed);
        if by_word {
            log::info!("Джарвис: активация ({source} «{wake_phrase}», ассистент «{resolved_profile_name}», уверенность {prob:.2})");
        } else {
            log::info!("Джарвис: активация ({source}, ассистент «{resolved_profile_name}»)");
        }
        let source_label = source.to_owned();
        let e = self.clone();
        std::thread::Builder::new()
            .name("converse".into())
            .stack_size(512 * 1024)
            .spawn(move || {
                struct ConverseGuard<'a> {
                    engine: &'a Engine,
                    completed: bool,
                }
                impl Drop for ConverseGuard<'_> {
                    fn drop(&mut self) {
                        if !self.completed {
                            self.engine.player.stop(true);
                            if let Some(l) = self.engine.st.lock().unwrap_or_else(|p| p.into_inner()).live.take() {
                                l.close();
                            }
                            {
                                let mut st = self.engine.st.lock().unwrap_or_else(|p| p.into_inner());
                                st.pending_wake = None;
                                st.dialog_profile_id = None;
                                st.busy = false;
                                st.live = None;
                                st.aborted = false;
                                st.hold.clear();
                                st.holding = false;
                                st.echo = EchoWindow::default();
                                st.playback_started_at = None;
                                st.playback_ends_at = None;
                                st.end_reason = None;
                            }
                            self.engine.store.set_dialog_profile(None);
                            self.engine.leds.configure(&self.engine.store.led_for());
                            self.engine.reset_wake.store(true, Ordering::Relaxed);
                            crate::vqe_ctl::set_asr_mode(false);
                            self.engine.leds.set(Mode::Off);
                        }
                    }
                }
                let mut guard = ConverseGuard { engine: &e, completed: false };
                let preroll = if by_word { clip.clone() } else { vec![] };
                let failure = if let Some(target) = target {
                    e.plugin_wake_turn(target, &clip, epoch);
                    None
                } else {
                    e.converse(
                        source_label,
                        by_word,
                        sure,
                        preroll,
                        clip,
                        raw_clip,
                        wake_at,
                        prob,
                        wake_id,
                        wake_phrase,
                        Some(resolved_profile_id),
                    )
                };
                guard.completed = true;
                *e.phrase_spot.lock().unwrap() = None;
                let queued = {
                    let mut st = e.st.lock().unwrap();
                    let q = st.pending_wake.take();
                    st.dialog_profile_id = None;
                    if q.is_some() {
                        st.last_wake = None;
                    }
                    st.busy = false;
                    st.live = None;
                    st.aborted = false;
                    st.hold.clear();
                    st.holding = false;
                    st.echo = EchoWindow::default();
                    st.playback_started_at = None;
                    st.playback_ends_at = None;
                    st.end_reason = None;
                    q
                };
                e.store.set_dialog_profile(None);
                e.leds.configure(&e.store.led_for());
                e.reset_wake.store(true, Ordering::Relaxed);
                crate::vqe_ctl::set_asr_mode(false);
                if !e.saying.load(Ordering::Relaxed) {
                    e.leds.set(Mode::Off);
                }
                if let Some(failure) = failure && queued.is_none() {
                    e.announce_voice_failure(failure);
                }
                if let Some(pw) = queued {
                    e.begin_wake_profile(&pw.source, &pw.phrase, pw.prob, None, pw.profile_id, None);
                }
            })
            .expect("поток разговора");
    }

    fn instructions(&self, s: &Settings, p: &Profile) -> String {
        self.instructions_with_wake(s, p, &self.listener.phrase())
    }

    fn instructions_with_wake(&self, s: &Settings, p: &Profile, phrase: &str) -> String {
        self.instructions_with_options(s, p, phrase, true, false)
    }

    fn instructions_with_options(
        &self,
        s: &Settings,
        p: &Profile,
        phrase: &str,
        include_memory: bool,
        use_default_prompt: bool,
    ) -> String {
        let mut text = if use_default_prompt {
            crate::settings::DEFAULT_PROMPT.into()
        } else {
            s.prompt_text(&p.prompt)
        };
        if use_default_prompt || p.prompt == "jarvis" || p.prompt == "bro" {
            text = text.replacen("Ты — Джарвис", &format!("Ты — «{phrase}»"), 1);
        }
        let persona = text.clone();
        let n = lang_name(&s.language);
        if !n.is_empty() {
            text += &format!(
                "\n\nХозяин всегда говорит на {n} языке. Понимай его речь как {n}, даже если она звучит неразборчиво или похоже на другой язык, и отвечай только на {n}."
            );
        }
        if !s.city.is_empty() {
            text += &format!("\n\nХозяин живёт в городе {} — погода, время и новости по умолчанию для него.", s.city);
        }
        text += "\n\nЕсли пользователь явно просит замолчать, остановиться, уйти или завершить разговор (в любой разговорной или краткой форме), сразу вызови инструмент end_conversation и ничего не отвечай вслух. По собственной инициативе завершать разговор запрещено: без явной просьбы пользователя end_conversation не вызывай (сервер всё равно отклонит такой вызов). Останавливай музыку только по явной просьбе про музыку.\n\nЕсли нужные показатели (датчики Home Assistant, температуры, сеть, сервер, ПК, состояния устройств) уже даны в контексте — отвечай сразу числами и фактами без пауз и без фраз «секунду, гляну». Быстрые локальные инструменты (умный дом, ПК, таймеры) вызывай молча. Только для долгого инструмента (поиск в интернете, музыка, сложная задача) можно ОДИН раз за ответ коротко сказать вслух живую фразу — «Сейчас поищу», «Секунду, врубаю твои любимые треки» — и сразу вызвать инструмент в этом же ходе. Никогда не заканчивай ход одним обещанием «секунду, гляну/проверю» без реального вызова инструмента. \
Если вызываешь несколько инструментов подряд или повторяешь вызов — больше никаких таких фраз: молча дождись результата и скажи итог, не повторяя уже сказанное в первой фразе (для запуска или переключения музыки достаточно 1–2 слов: «Включил», «Готово», «Всё, сделал»). \
На простые вопросы и быстрые команды (включить свет, громкость) отвечай сразу, без таких фраз.";
        if s.is_night() {
            text += "\n\nСейчас ночь, в доме могут спать: отвечай коротко и спокойно, без длинных списков.";
        }
        if p.engine == "gemini" {
            text += "\n\nЕсли человек только позвал тебя или пока думает и тянет «эээ», «ааа», дождись продолжения. Отвечай, когда он закончил мысль.";
            if p.web_search {
                text += " Используй Google Search, если просят поискать или нужны актуальные сведения. Если поиск ничего не нашёл, скажи об этом.";
            }
        }
        if include_memory {
            match &self.tools.memory {
                // общая память разговора: у всех ассистентов, переживает перезапуск
                Some(m) => text += &crate::memory::instructions(m, p.engine == "chatgpt"),
                None => {
                    let h = self.journal.history();
                    if !h.is_empty() {
                        let ctx: Vec<_> = h.iter().map(|t| serde_json::json!({"user": t.text, "jarvis": t.answer})).collect();
                        text += &format!("\n\nПредыдущие реплики разговора: {}", serde_json::Value::Array(ctx));
                    }
                }
            }
        }
        if p.engine == "chatgpt" && self.tools.memory.is_some() {
            // напоминание после истории: в длинном чате модель иначе сползает в обычный стиль ChatGPT
            let persona = persona.trim();
            let persona = if persona.chars().count() > 2500 { format!("{}…", persona.chars().take(2500).collect::<String>()) } else { persona.to_owned() };
            let sched_hint = if s.native_timers || s.standalone_no_alice {
                "таймеры, будильники, напоминания и Bluetooth выполняет сам Джарвис локально через schedule и bluetooth"
            } else {
                "таймеры и будильники ставит Алиса на этой же колонке, так что не говори, что не умеешь"
            };
            text += &format!(
                "\n\nГлавное, не забывай: ты — голосовой ассистент «{phrase}» внутри умной колонки Яндекс Станция у хозяина дома, \
а не ChatGPT в приложении. Говоришь вслух, коротко, своим характером. Что делать на колонке (музыка, YouTube, свет, \
поиск, погода, таймеры, будильники, напоминания) — передаёшь бэкенду, он делает: {sched_hint}. Твой характер:\n{persona}"
            );
        }
        text + rules::SPEAKER_CONTENT_RULES + rules::SPEAKER_WAIT_RULES + &rules::identity(phrase)
    }

    fn voice_instructions(&self, s: &Settings, p: &Profile) -> String {
        self.voice_instructions_with_wake(s, p, &self.listener.phrase())
    }

    fn voice_instructions_with_wake(&self, s: &Settings, p: &Profile, phrase: &str) -> String {
        let mut out = self.instructions_with_wake(s, p, phrase);
        if p.engine == "chatgpt" && !p.is_classic() {
            out += rules::CHATGPT_LIVE_DELEGATION_RULES;
        }
        out
    }

    /// Кто думает и управляет домом, когда голосовая модель передаёт задачу: модель подписки ChatGPT.
    fn brain(&self, p: &Profile) -> chatgpt::Brain {
        let (host, tools, p) = (self.host.clone(), self.tools.clone(), p.clone());
        Arc::new(move |task: String| {
            let (host, tools, p) = (host.clone(), tools.clone(), p.clone());
            Box::pin(async move {
                // вход и подготовка дома параллельно; инструменты зависят от загруженного каталога
                let t0 = Instant::now();
                let ((ctx, defs), auth) = tokio::join!(tools.prepare(), async {
                    host.provider("chatgpt")?.request("auth.token", serde_json::Value::Null, Duration::from_secs(20)).await
                });
                log::info!("бэкенд: контекст и инструменты за {:.2} с", t0.elapsed().as_secs_f64());
                let instr = format!("{}{ctx}", rules::BACKEND_RULES);
                chatgpt::ask_codex_with_history_detail(&host, auth?, &p, &instr, &[], &task, Some(&tools), defs).await
            })
        })
    }

    fn chat_thread(&self) -> String {
        if let Some(m) = &self.tools.memory {
            return m.thread();
        }
        std::fs::read(self.data.join("chatgpt-chat.json"))
            .ok()
            .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
            .and_then(|v| v.get("id").and_then(|x| x.as_str()).map(String::from))
            .unwrap_or_default()
    }

    /// Открыть разговор с моделью тем движком, который выбран у ассистента.
    #[allow(dead_code)]
    fn new_session(&self, s: &Settings, p: &Profile) -> Arc<dyn Session> {
        self.new_session_with_wake(s, p, &self.listener.phrase())
    }

    /// Открыть разговор с моделью с явным словом активации.
    fn new_session_with_wake(&self, s: &Settings, p: &Profile, phrase: &str) -> Arc<dyn Session> {
        if p.is_classic() {
            return crate::classic_voice::Classic::open_with(
                &self.rt,
                self.host.clone(),
                self.tools.clone(),
                self.journal.clone(),
                s.clone(),
                p.clone(),
                self.instructions_with_wake(s, p, phrase),
                phrase.to_owned(),
                Some(self.gemini_pool.clone()),
                Some(self.proxy.clone()),
                f32::from_bits(self.input_bg_bits.load(Ordering::Relaxed)),
            );
        }
        if ["", "live", "openai", "gemini", "grok", "eleven_realtime"].contains(&p.engine.as_str()) {
            let eleven_fallbacks = if p.engine == "eleven_realtime" {
                vec![
                    (
                        "промпт без общей памяти".to_string(),
                        self.instructions_with_options(s, p, phrase, false, false),
                    ),
                    (
                        "базовый нейтральный промпт".to_string(),
                        self.instructions_with_options(s, p, phrase, false, true),
                    ),
                ]
            } else {
                Vec::new()
            };
            return crate::cloud_voice::Voice::open_with(
                &self.rt,
                self.host.clone(),
                Some(self.tools.clone()),
                self.journal.clone(),
                s.clone(),
                p.clone(),
                self.instructions_with_wake(s, p, phrase),
                crate::cloud_voice::VoiceOptions {
                    gemini_pool: Some(self.gemini_pool.clone()),
                    store: Some(self.store.clone()),
                    proxy: Some(self.proxy.clone()),
                    allow_failover: true,
                    eleven_fallbacks,
                },
            );
        }
        chatgpt::ChatGptSession::open(
            &self.rt,
            chatgpt::Open {
                host: self.host.clone(),
                voice: p.voice.clone(),
                thread: self.chat_thread().into(),
                instructions: self.voice_instructions_with_wake(s, p, phrase),
                brain: Some(self.brain(p)),
                journal: self.journal.clone(),
                memory: self.tools.memory.clone(),
                proxy: Some(self.proxy.clone()),
            },
        )
    }

    /// Выбранная текстовая модель памяти или очередь подключённых провайдеров в режиме автовыбора.
    pub fn summarizer(&self) -> crate::memory::Summarizer {
        let (host, store, tools, gemini_pool) = (
            self.host.clone(),
            self.store.clone(),
            self.tools.clone(),
            self.gemini_pool.clone(),
        );
        Arc::new(move |instructions: String, text: String| {
            let (host, store, tools, gemini_pool) = (
                host.clone(),
                store.clone(),
                tools.clone(),
                gemini_pool.clone(),
            );
            Box::pin(async move {
                let s = store.get();
                let mut error = crate::memory::NO_SUMMARIZER.to_string();
                for provider in crate::llm::memory_candidates(&host, &s) {
                    let profile = Profile {
                        engine: provider.into(), backend_model: crate::llm::memory_model(&s, provider).into(),
                        effort: "low".into(), web_search: false, ..Default::default()
                    };
                    match crate::llm::ask_with_pool(&host, &s, &profile, &instructions, &text, &tools, vec![], Some(&gemini_pool)).await {
                        Ok(summary) => return Ok(summary),
                        Err(why) => error = why,
                    }
                }
                Err(error)
            })
        })
    }

    fn start_voice(&self, sess: &dyn Session) -> Result<(), String> {
        self.player.start(sess.rate()).map_err(|e| e.to_string())?;
        self.player.set_boost(sess.out_boost());
        Ok(())
    }

    pub fn play_sound(&self, kind: crate::sounds::Sound) {
        if kind == crate::sounds::Sound::Timer {
            self.play_timer_chime(None);
            return;
        }
        let s = crate::sounds::load(kind, crate::sounds::NATIVE_RATE);
        if self.player.start(s.rate).is_ok() {
            self.player.set_direct(s.native);
            let _ = self.player.write(&vec![0; s.rate / 10]);
            for chunk in s.pcm.chunks((s.rate / 5).max(1)) {
                if self.player.write(chunk).is_err() {
                    break;
                }
            }
            let wait = Duration::from_secs(((s.pcm.len() / s.rate.max(1)) as u64).saturating_add(2));
            self.player.finish(wait);
        }
    }

    pub fn play_timer_chime(&self, ramp: Option<&Arc<AlarmRampHandle>>) {
        let s = crate::sounds::load(crate::sounds::Sound::Timer, crate::sounds::NATIVE_RATE);
        if self.player.start(s.rate).is_ok() {
            self.player
                .set_direct(s.native || ramp.is_some_and(|r| r.hw_ramp()));
            let _ = self.player.write(&vec![0; s.rate / 10]);
            if let Some(r) = ramp {
                r.mark_audio_started();
            }
            let chunk_len = (s.rate / 20).max(1);
            let mut scaled = Vec::with_capacity(chunk_len);
            for chunk in s.pcm.chunks(chunk_len) {
                if !self.timers.is_ringing() || (self.talking() && !self.alarm_blocks_voice()) {
                    self.player.stop(true);
                    return;
                }
                let gain = ramp.map_or(1.0, |r| r.software_gain());
                let ok = if (gain - 1.0).abs() < 1e-4 {
                    self.player.write(chunk)
                } else {
                    scale_pcm_into(chunk, gain, &mut scaled);
                    self.player.write(&scaled)
                };
                if ok.is_err() {
                    return;
                }
                std::thread::sleep(Duration::from_millis(45));
            }
            for _ in 0..40 {
                if !self.timers.is_ringing() || (self.talking() && !self.alarm_blocks_voice()) {
                    self.player.stop(true);
                    return;
                }
                if !self.player.playing() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            self.player.finish(Duration::from_millis(500));
        }
    }

    fn stream_custom_alarm_while(
        &self,
        path: &std::path::Path,
        should_continue: impl Fn() -> bool,
        max_duration: Option<Duration>,
        ramp: Option<&Arc<AlarmRampHandle>>,
    ) -> Result<bool, String> {
        let rate = crate::sounds::NATIVE_RATE;
        self.player.start(rate).map_err(|e| e.to_string())?;
        self.player.set_direct(true);
        let _ = self.player.write(&vec![0i16; rate / 10]);
        let started = Instant::now();
        let mut next_write = started;
        let mut played_any = false;
        let mut stopped_early = false;
        let mut scaled = Vec::<i16>::with_capacity(rate / 20);
        let res = crate::sounds::stream_alarm_file(path, |chunk| {
            if !should_continue() || max_duration.is_some_and(|d| started.elapsed() >= d) {
                stopped_early = true;
                return Ok(false);
            }
            while Instant::now() + Duration::from_millis(120) < next_write {
                if !should_continue() || max_duration.is_some_and(|d| started.elapsed() >= d) {
                    stopped_early = true;
                    return Ok(false);
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            if let Some(r) = ramp {
                r.mark_audio_started();
            }
            let gain = 0.85 * ramp.map_or(1.0, |r| r.software_gain());
            scale_pcm_into(chunk, gain, &mut scaled);
            self.player.write(&scaled).map_err(str::to_owned)?;
            played_any = true;
            let step = Duration::from_secs_f64(chunk.len() as f64 / rate as f64);
            next_write = next_write.max(Instant::now()) + step;
            Ok(true)
        });
        if let Err(e) = res {
            self.player.stop(true);
            return Err(e);
        }
        if stopped_early || !should_continue() || max_duration.is_some_and(|d| started.elapsed() >= d) {
            self.player.stop(true);
            return Ok(played_any);
        }
        while self.player.playing() {
            if !should_continue() || max_duration.is_some_and(|d| started.elapsed() >= d) {
                self.player.stop(true);
                return Ok(played_any);
            }
            if Instant::now() >= next_write {
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        self.player.finish(Duration::from_millis(600));
        Ok(played_any)
    }

    pub fn play_custom_alarm_for(&self, alarm_id: Option<&str>, ramp: Option<&Arc<AlarmRampHandle>>) -> bool {
        let Some(path) = crate::sounds::resolve_alarm_sound_file(&self.data, alarm_id) else {
            return false;
        };
        match self.stream_custom_alarm_while(
            &path,
            || self.timers.is_ringing() && (!self.talking() || self.alarm_blocks_voice()),
            None,
            ramp,
        ) {
            Ok(played) => played,
            Err(e) => {
                log::warn!("будильник: не удалось воспроизвести свою мелодию ({e}), включаю стандартную");
                false
            }
        }
    }

    pub fn stop_alarm_preview(&self) {
        let was_preview = self.alarm_preview.swap(false, Ordering::AcqRel);
        let prev_provider = self.alarm_preview_provider.lock().unwrap().take();
        if was_preview {
            self.player.interrupt_now();
        }
        if let Some(pid) = prev_provider {
            let music = self.music.clone();
            let host = self.host.clone();
            self.rt.spawn(async move {
                let _ = music
                    .call_provider(&host, &pid, "stop", serde_json::Value::Null)
                    .await;
            });
        }
    }

    pub fn play_alarm_stream(&self, url: &str, ramp: &Arc<AlarmRampHandle>) -> bool {
        let target = match crate::music::parse_alarm_stream_url(url) {
            Ok(t) => t,
            Err(e) => {
                log::warn!("будильник: некорректная ссылка «{url}» ({e}), включаю стандартный сигнал");
                return false;
            }
        };
        let Some(provider) = self.host.music_provider(target.provider_id) else {
            log::warn!(
                "будильник: плагин «{}» не запущен для «{url}», включаю стандартный сигнал",
                target.provider_id
            );
            return false;
        };
        *self.alarm_stream.lock().unwrap() = Some(AlarmStreamState {
            provider_id: target.provider_id.to_string(),
            ramp: ramp.clone(),
        });
        let base_vol = self.store.with(|s| s.music_volume);
        let init_vol = crate::music::music_gain(self.alarm_music_volume(base_vol), self.ducks_music())
            * ramp.software_gain();
        let p = provider.clone();
        let _ = self
            .rt
            .block_on(p.runtime.notify("volume", serde_json::json!({ "v": init_vol })));
        let mut restarts = 0u8;
        loop {
            if !self.timers.is_ringing() {
                self.stop_alarm_stream_and_wait(target.provider_id);
                return true;
            }
            let music = self.music.clone();
            let host = self.host.clone();
            let pid = target.provider_id;
            let op = target.op;
            let args = target.args.clone();
            let launch = self.rt.block_on(async {
                let mut fut = std::pin::pin!(music.call_provider(&host, pid, op, args));
                let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
                loop {
                    tokio::select! {
                        res = &mut fut => return Ok(res),
                        _ = tokio::time::sleep(Duration::from_millis(150)) => {
                            if !self.timers.is_ringing() {
                                return Err("dismissed");
                            }
                            if tokio::time::Instant::now() >= deadline {
                                return Err("timeout");
                            }
                        }
                    }
                }
            });
            match launch {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => {
                    log::warn!("будильник: не удалось запустить поток ({e}), включаю стандартный сигнал");
                    self.stop_alarm_stream_and_wait(target.provider_id);
                    return false;
                }
                Err("dismissed") => {
                    self.stop_alarm_stream_and_wait(target.provider_id);
                    return true;
                }
                Err(_) => {
                    log::warn!("будильник: таймаут запуска потока ({url}), включаю стандартный сигнал");
                    self.stop_alarm_stream_and_wait(target.provider_id);
                    return false;
                }
            }

            let launched_at = Instant::now();
            let mut playing_since: Option<Instant> = None;
            loop {
                if !self.timers.is_ringing() {
                    self.stop_alarm_stream_and_wait(target.provider_id);
                    return true;
                }
                let active_now = self.music.active_provider_id().as_deref() == Some(target.provider_id);
                let st = self.music.state();
                if active_now && st.playing {
                    if playing_since.is_none() {
                        playing_since = Some(Instant::now());
                        ramp.mark_audio_started();
                    }
                } else if active_now && !st.active && !st.playing {
                    if let Some(started_play) = playing_since {
                        if started_play.elapsed() < Duration::from_secs(5) {
                            log::warn!("будильник: поток прервался слишком быстро, включаю стандартный сигнал");
                            self.stop_alarm_stream_and_wait(target.provider_id);
                            return false;
                        }
                        break;
                    } else if launched_at.elapsed() >= Duration::from_millis(2500) {
                        log::warn!("будильник: провайдер не запустил воспроизведение, включаю стандартный сигнал");
                        self.stop_alarm_stream_and_wait(target.provider_id);
                        return false;
                    }
                } else if !active_now && playing_since.is_some() {
                    log::warn!("будильник: активный источник сменился во время звонка, включаю стандартный сигнал");
                    self.stop_alarm_stream_and_wait(target.provider_id);
                    return false;
                }
                if playing_since.is_none() && launched_at.elapsed() >= Duration::from_secs(12) {
                    log::warn!("будильник: поток не начал играть за 12 с, включаю стандартный сигнал");
                    self.stop_alarm_stream_and_wait(target.provider_id);
                    return false;
                }
                let poll_ms = if playing_since.is_none() { 50 } else { 150 };
                std::thread::sleep(Duration::from_millis(poll_ms));
            }
            if restarts >= 2 {
                log::warn!("будильник: поток завершился после повторов, перехожу на стандартный сигнал");
                self.stop_alarm_stream_and_wait(target.provider_id);
                return false;
            }
            restarts += 1;
        }
    }

    pub async fn start_alarm_stream_preview(self: &Arc<Self>, url: &str) -> Result<bool, String> {
        let target = crate::music::parse_alarm_stream_url(url)?;
        if self.host.music_provider(target.provider_id).is_none() {
            let name = if target.provider_id == "youtube" { "YouTube" } else { "Яндекс Музыка" };
            return Err(format!("Включите плагин «{name}» в разделе «Подключения»."));
        }
        if self.talking() || self.timers.is_ringing() || self.player.playing() {
            return Err("Колонка сейчас занята.".into());
        }
        self.alarm_preview.store(true, Ordering::Release);
        *self.alarm_preview_provider.lock().unwrap() = Some(target.provider_id.to_string());
        let res = tokio::time::timeout(
            Duration::from_secs(15),
            self.music
                .call_provider(&self.host, target.provider_id, target.op, target.args),
        )
        .await;
        match res {
            Ok(Ok(_)) => {
                let e = self.clone();
                let pid = target.provider_id;
                tokio::spawn(async move {
                    let started = Instant::now();
                    while started.elapsed() < Duration::from_secs(10) {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        if !e.alarm_preview.load(Ordering::Acquire)
                            || e.talking()
                            || e.timers.is_ringing()
                        {
                            break;
                        }
                        if started.elapsed() >= Duration::from_secs(2)
                            && (e.music.active_provider_id().as_deref() != Some(pid)
                                || (!e.music.state().active && !e.music.state().playing))
                        {
                            break;
                        }
                    }
                    e.stop_alarm_preview();
                });
                Ok(true)
            }
            Ok(Err(err)) => {
                self.stop_alarm_preview();
                Err(err)
            }
            Err(_) => {
                self.stop_alarm_preview();
                Err("Таймаут запуска потока по ссылке.".into())
            }
        }
    }

    pub fn toggle_alarm_preview_for(self: &Arc<Self>, alarm_id: Option<String>) -> Result<bool, String> {
        if self.is_alarm_previewing() {
            self.stop_alarm_preview();
            return Ok(false);
        }
        if self.talking() || self.timers.is_ringing() || self.player.playing() {
            return Err("Колонка сейчас занята.".into());
        }
        self.alarm_preview.store(true, Ordering::Release);
        let e = self.clone();
        std::thread::Builder::new()
            .name("alarm-preview".into())
            .stack_size(512 * 1024)
            .spawn(move || {
                if let Some(path) = crate::sounds::resolve_alarm_sound_file(&e.data, alarm_id.as_deref()) {
                    if let Err(err) = e.stream_custom_alarm_while(
                        &path,
                        || {
                            e.alarm_preview.load(Ordering::Acquire)
                                && !e.talking()
                                && !e.timers.is_ringing()
                        },
                        Some(Duration::from_secs(10)),
                        None,
                    ) {
                        log::warn!("будильник: ошибка проверки мелодии: {err}");
                    }
                } else {
                    let s = crate::sounds::load(crate::sounds::Sound::Timer, crate::sounds::NATIVE_RATE);
                    if e.player.start(s.rate).is_ok() {
                        e.player.set_direct(s.native);
                        let _ = e.player.write(&vec![0; s.rate / 10]);
                        let chunk_len = (s.rate / 20).max(1);
                        for chunk in s.pcm.chunks(chunk_len) {
                            if !e.alarm_preview.load(Ordering::Acquire)
                                || e.talking()
                                || e.timers.is_ringing()
                            {
                                e.player.stop(true);
                                break;
                            }
                            if e.player.write(chunk).is_err() {
                                break;
                            }
                            std::thread::sleep(Duration::from_millis(45));
                        }
                        if e.alarm_preview.load(Ordering::Acquire) {
                            e.player.finish(Duration::from_secs(2));
                        } else {
                            e.player.stop(true);
                        }
                    }
                }
                e.alarm_preview.store(false, Ordering::Release);
            })
            .map_err(|err| {
                self.alarm_preview.store(false, Ordering::Release);
                err.to_string()
            })?;
        Ok(true)
    }

    pub fn toggle_alarm_preview(self: &Arc<Self>) -> Result<bool, String> {
        self.toggle_alarm_preview_for(None)
    }

    fn play_direct_sound(&self, s: &crate::sounds::DecodedSound, label: &str) {
        if let Err(e) = self.player.start(s.rate) {
            log::warn!("wifi_ap: не удалось запустить плеер для {label} ({e}) — повторяю через 1.2 с");
            std::thread::sleep(Duration::from_millis(1200));
            if let Err(e2) = self.player.start(s.rate) {
                log::warn!("wifi_ap: повторный запуск плеера для {label} не удался: {e2}");
                return;
            }
        }
        self.player.set_direct(s.native);
        if let Err(e) = self.player.write(&vec![0; s.rate / 10]) {
            log::warn!("wifi_ap: ошибка тишины перед {label}: {e}");
            self.player.stop(true);
            return;
        }
        for chunk in s.pcm.chunks((s.rate / 5).max(1)) {
            if let Err(e) = self.player.write(chunk) {
                log::warn!("wifi_ap: ошибка вывода {label}: {e}");
                self.player.stop(true);
                return;
            }
        }
        let wait = Duration::from_secs(((s.pcm.len() / s.rate.max(1)) as u64).saturating_add(4));
        self.player.finish(wait);
    }

    pub fn play_wifi_prompt(&self, kind: crate::sounds::WifiPrompt) {
        let s = match crate::sounds::load_wifi_prompt(kind, crate::sounds::NATIVE_RATE) {
            Ok(s) => s,
            Err(e) => {
                log::warn!("wifi_ap: не удалось декодировать голосовую подсказку {kind:?}: {e}");
                return;
            }
        };
        self.play_direct_sound(&s, "голосовой подсказки");
    }

    pub fn play_wifi_connected(&self, ip: Option<std::net::Ipv4Addr>, port: u16) {
        if let Some(ip) = ip {
            match crate::sounds::compose_wifi_connected_ip(ip, port, crate::sounds::NATIVE_RATE) {
                Ok(s) => {
                    self.play_direct_sound(&s, "озвучки IP-адреса");
                    return;
                }
                Err(e) => log::warn!("wifi_ap: не удалось собрать озвучку IP {ip}:{port}: {e}"),
            }
        }
        self.play_wifi_prompt(crate::sounds::WifiPrompt::Ok);
    }

    pub fn volume_button_feedback(&self, level: i64) {
        self.leds.flash_volume(level);
        let data = self.data.clone();
        self.rt.spawn_blocking(move || {
            static VOLUME_CLICK: Mutex<()> = Mutex::new(());
            let Ok(_playing) = VOLUME_CLICK.try_lock() else { return };
            let sound = crate::sounds::load(crate::sounds::Sound::Volume, crate::sounds::NATIVE_RATE);
            // ALSA mixes this short cue independently of music and speech.
            let player = Player::new(&data, Box::new(|| 50), Box::new(|| 1.0));
            if player.start(sound.rate).is_err() { return; }
            player.set_direct(sound.native);
            let _ = player.write(&vec![0; sound.rate / 20]);
            if player.write(&sound.pcm).is_ok() { player.finish(Duration::from_secs(2)); }
            else { player.stop(true); }
        });
    }

    pub fn play_scenario_sound(&self, id: &str, volume: u8) -> Result<(), String> {
        let sound = crate::sounds::scenario_sound(&self.data, id)?;
        if self.talking() || self.player.playing() || self.timers.is_ringing()
            || self.saying.compare_exchange(false, true, Ordering::SeqCst, Ordering::Relaxed).is_err()
        {
            return Err("Колонка сейчас занята.".into());
        }
        let epoch = self.speech_epoch.load(Ordering::Acquire);
        let result = (|| {
            self.player.start(sound.rate).map_err(|e| e.to_string())?;
            self.player.set_direct(true);
            for chunk in sound.pcm.chunks(sound.rate / 10) {
                if self.speech_epoch.load(Ordering::Acquire) != epoch {
                    return Err(INTERRUPTED.into());
                }
                let scaled: Vec<_> = chunk.iter().map(|&s| (i32::from(s) * i32::from(volume.min(100)) / 100) as i16).collect();
                self.player.write(&scaled)?;
            }
            self.player.finish_checked(Duration::from_secs(8)).map_err(|e| e.to_string())
        })();
        if result.is_err() && self.speech_epoch.load(Ordering::Acquire) == epoch { self.player.stop(true); }
        self.saying.store(false, Ordering::Release);
        result
    }

    pub fn iot_earcon(&self, cmd: &str, ok: bool) {
        let kind = if ok { crate::sounds::iot_sound_for(cmd) } else { crate::sounds::Sound::Error };
        self.play_sound(kind);
    }

    fn earcon(&self, ok: bool) {
        self.play_sound(if ok { crate::sounds::Sound::TurnOn } else { crate::sounds::Sound::Error });
    }

    fn should_announce_failure(&self, failure: &crate::voice_error::VoiceFailure, now: Instant) -> bool {
        if failure.expected {
            return false;
        }
        let key = failure.cooldown_key();
        let mut last = self.last_error_notice.lock().unwrap();
        if let Some((prev_key, at)) = last.as_ref()
            && *prev_key == key
            && now.saturating_duration_since(*at) < Duration::from_secs(20)
        {
            return false;
        }
        *last = Some((key, now));
        true
    }

    /// Единый обработчик финального отказа реального голосового диалога (issue #34):
    /// короткий диагноз через штатный `START_VOCALIZE` Алисы без повторного вызова сломанного AI.
    fn announce_voice_failure(self: &Arc<Self>, failure: crate::voice_error::VoiceFailure) {
        if failure.expected {
            return;
        }
        log::warn!("{}", failure.log_line());
        if !self.should_announce_failure(&failure, Instant::now()) {
            return;
        }
        self.leds.flash_error();
        if !self.store.with(|s| s.voice_error_alice) {
            return;
        }
        if self.store.is_night() {
            log::info!("диагностика голоса: ночной режим — короткий сигнал вместо речи Алисы");
            self.earcon(false);
            return;
        }
        if self
            .error_speaking
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let tz = self.store.timezone();
        let phrase = failure.alice_phrase(&tz);
        let epoch = self.speech_epoch.load(Ordering::SeqCst);
        let engine = self.clone();
        let _ = std::thread::Builder::new()
            .name("alice-diag".into())
            .stack_size(256 * 1024)
            .spawn(move || {
                struct SpeakingGuard<'a>(&'a Engine);
                impl Drop for SpeakingGuard<'_> {
                    fn drop(&mut self) {
                        self.0.error_speaking.store(false, Ordering::SeqCst);
                    }
                }
                let _guard = SpeakingGuard(&engine);
                if engine.speech_epoch.load(Ordering::SeqCst) != epoch || engine.talking() {
                    return;
                }
                log::info!("диагностика Алисой: «{phrase}»");
                if let Err(err) = alice::vocalize(&phrase, Duration::from_secs(15), || {
                    engine.speech_epoch.load(Ordering::SeqCst) != epoch || engine.talking()
                }) {
                    log::info!("диагностика Алисой недоступна ({err}) — локальный сигнал");
                    if engine.speech_epoch.load(Ordering::SeqCst) == epoch && !engine.talking() {
                        engine.earcon(false);
                    }
                }
            });
    }

    /// Один разговор от слова (или кнопки) до тишины.
    /// Возвращает `Some(VoiceFailure)` только при реальном сбое после всех автопереключений.
    #[allow(clippy::too_many_arguments)]
    fn converse(
        self: &Arc<Self>,
        source: String,
        by_word: bool,
        sure: bool,
        preroll: Vec<i16>,
        clip: Vec<i16>,
        raw_clip: Vec<i16>,
        wake_at: Instant,
        wake_prob: f32,
        wake_id: Option<String>,
        wake_phrase: String,
        target_profile_id: Option<String>,
    ) -> Option<crate::voice_error::VoiceFailure> {
        let s = self.store.get();
        let p = target_profile_id
            .as_deref()
            .and_then(|id| s.profiles.iter().find(|p| p.id == id).cloned())
            .unwrap_or_else(|| s.active_profile());
        if by_word
            && s.counteractivation_enabled
            && self.bio.available()
            && clip.len() >= 3200
            && raw_clip.len() == clip.len()
            && let Some(score) = self.bio.counteractivation_score(&clip, &raw_clip)
            && score >= 0.5
        {
            log::info!("Джарвис: активация отменена контрактивацией (score {score:.2})");
            return None;
        }
        if by_word && s.bio_enabled && self.bio.available() && clip.len() >= 16000 {
            let bio = self.bio.clone();
            let bio_clip = clip.clone();
            std::thread::spawn(move || {
                if let Some(a) = bio.analyze(&bio_clip) {
                    if let Some(m) = bio.match_speaker(&a.emb) {
                        log::info!("биометрия: голос «{}» (сходство {:.2}, уверен={})", m.name, m.score, m.confident);
                    } else if crate::bio::is_child(a.age) {
                        log::info!("биометрия: детский голос (age {:.2})", a.age);
                    }
                }
            });
        }
        let provider_id = if p.is_classic() {
            "classic"
        } else {
            match p.engine.as_str() {
                "" | "live" => "openai",
                "eleven_realtime" => "elevenlabs",
                id => id,
            }
        };
        let missing = profile_missing(&self.host, &s, &p);
        if !missing.is_empty() {
            if by_word { self.wait_for_local_phrase(wake_at); }
            if self.st.lock().unwrap().aborted { return None; }
            self.journal.fail(&missing);
            return Some(crate::voice_error::classify(
                provider_id,
                crate::voice_error::Stage::Config,
                &missing,
                None,
                false,
            ));
        }
        if !p.is_classic() && p.engine == "gemini" {
            let all_keys = crate::gemini_pool::effective_keys(&s.gemini_keys, &s.gemini_key);
            let models = crate::gemini_pool::selected_live_models(&p);
            let now = crate::gemini_pool::now_unix();
            if self.gemini_pool.candidates(&all_keys, &s.gemini_key, &models, now).is_empty() {
                let tz = self.store.timezone();
                let failure = self.gemini_pool.all_exhausted_failure(&all_keys, &models, now, &tz);
                log::warn!("Gemini: {} | Что делать: {}", failure.detail, failure.action);
                self.journal.fail(&failure.detail);
                return Some(failure);
            }
        }
        {
            let t = self.tools.clone();
            self.rt.spawn(async move { t.prewarm().await });
        }
        let idle = p.effective_idle_s();
        let mut events = DialogEvents::new(&self.host, &p);
        if sure {
            events.listening(&source, by_word.then_some(wake_prob));
        }
        let mut sess: Option<Arc<dyn Session>> = None;
        let mut out = None;
        let mut speaking = false;
        let mut was_working = false;
        let mut answered = false;
        let mut user_spoke = !by_word;
        let mut checked = 0i64;
        let mut checked_text = String::new();
        let mut pre_checked = 0i64;
        let mut pre_checked_text = String::new();
        let mut pre_muted = false;
        let converse_epoch = self.speech_epoch.load(Ordering::SeqCst);
        let opening_at = wake_at;
        let mut ready_at = Instant::now();
        let mut last_voice: Option<Instant> = None;
        let mut close_armed_at: Option<Instant> = None;
        let close_after_flag = Arc::new(AtomicBool::new(false));
        let stop_session_flag = Arc::new(AtomicBool::new(false));
        let active_session: Arc<Mutex<Option<std::sync::Weak<dyn Session>>>> = Arc::default();
        let wake_ctx = (by_word
            && source == "слово"
            && fastcmd::norm_text(&wake_phrase) == fastcmd::norm_text(crate::wake_profiles::DEFAULT_PHRASE)
            && self.store.train_voice_review()
            && self.host.provider("training").is_ok()
            && self.listener.is_default_phrase()
            && !std::path::Path::new("/data/opt/jarvisd/no-mic").exists()
            && !clip.is_empty())
        .then(|| {
            let wid = wake_id.unwrap_or_else(|| format!("w{}", crate::settings::rand_hex(6)));
            crate::tools::ActiveWake {
                wake_id: wid,
                clip: clip.clone(),
                prob: wake_prob,
            }
        });
        let _session_guard = self.tools.enter_voice_session(crate::tools::VoiceSessionContext {
            close_after_reply: {
                let flag = close_after_flag.clone();
                Arc::new(move || flag.store(true, Ordering::SeqCst))
            },
            stop_session: {
                let flag = stop_session_flag.clone();
                let active = active_session.clone();
                Arc::new(move || {
                    flag.store(true, Ordering::SeqCst);
                    if let Some(s) = active.lock().unwrap().as_ref().and_then(std::sync::Weak::upgrade) {
                        let d = s.dialog();
                        d.mute();
                        d.request_stop();
                        d.annotate("стоп", "");
                        d.request_close();
                    }
                })
            },
            stop_requested: stop_session_flag.clone(),
            user_turn: {
                let active = active_session.clone();
                Arc::new(move || {
                    active
                        .lock()
                        .unwrap()
                        .as_ref()
                        .and_then(std::sync::Weak::upgrade)
                        .map_or_else(
                            || crate::session::UserTurnSnapshot {
                                turn_id: 0,
                                text: String::new(),
                                user_turns: 0,
                                turn_complete: false,
                                user_finalized: false,
                                since_last_user_chunk: Duration::MAX,
                                has_recent_input: false,
                            },
                            |s| s.dialog().user_turn_snapshot(),
                        )
                })
            },
            verify_stop_intent: Some({
                let host = self.host.clone();
                let store = self.store.clone();
                let profile = p.clone();
                let gemini_pool = self.gemini_pool.clone();
                Arc::new(move |text: String| {
                    let host = host.clone();
                    let store = store.clone();
                    let profile = profile.clone();
                    let gemini_pool = gemini_pool.clone();
                    Box::pin(async move {
                        let s = store.get();
                        crate::llm::verify_user_stop_intent(&host, &s, &profile, &text, Some(gemini_pool.as_ref())).await
                    })
                })
            }),
            wake: wake_ctx,
        });
        let _ = sure;

        // открыть разговор с моделью и отдать ему весь звук с момента слова
        let open = |sess: &mut Option<Arc<dyn Session>>, out: &mut Option<std::sync::mpsc::Receiver<Vec<i16>>>, ready_at: &mut Instant| -> Result<(), Option<crate::voice_error::VoiceFailure>> {
            if by_word {
                self.leds.set(Mode::Thinking); // соединяюсь с моделью — бегущий огонёк
                emit_dialog_event_for(&self.host, "dialog.thinking", &p, serde_json::json!({}));
            }
            let x = self.new_session_with_wake(&s, &p, &wake_phrase);
            *active_session.lock().unwrap() = Some(Arc::downgrade(&x));
            // Отклик («Угу», «Да?») играет сразу, как только после слова короткая тишина, а не после
            // окна быстрых фраз Vosk (раньше это стоило 0.7 с). Слитную фразу не перебиваем.
            let mut reply_played = false;
            // «Мгновенно» — звук вместе с кольцом, даже если фраза слитная.
            if by_word && sure && s.wake_reply_enabled
                && let Some(cue) = self.wake_cue(&s, &p)
                && if s.wake_reply_instant {
                    !self.st.lock().unwrap().aborted
                } else {
                    self.quiet_after_wake(opening_at, wake_reply::FOLLOW_ON_GAP)
                }
            {
                self.play_wake_cue(&cue, &p.engine, opening_at);
                reply_played = true;
            }
            if by_word {
                self.wait_for_local_phrase(opening_at);
            }
            let (_, init_stats) = {
                let mut st = self.st.lock().unwrap();
                handoff_initial_audio(
                    &mut st,
                    if p.is_classic() { "classic" } else { &p.engine },
                    &preroll,
                    opening_at,
                    s.mic_boost_db,
                    reply_played,
                    &x,
                )
            };
            self.initial_audio.lock().unwrap().record(init_stats);
            log::debug!(
                "начальный буфер: preroll={}ms (в feed {}ms), hold={}ms, передано={}ms, отброшено preroll={}ms hold={}ms, отклик={}, речь={}",
                samples_to_ms(init_stats.preroll_samples as u64),
                samples_to_ms(init_stats.preroll_fed_samples as u64),
                samples_to_ms(init_stats.hold_samples as u64),
                samples_to_ms(init_stats.fed_samples as u64),
                samples_to_ms(init_stats.dropped_preroll_samples as u64),
                samples_to_ms(init_stats.dropped_hold_samples as u64),
                init_stats.has_wake_reply,
                init_stats.heard_input,
            );
            *sess = Some(x.clone());
            if init_stats.aborted {
                return Err(None);
            }
            if self.st.lock().unwrap().aborted {
                return Err(None);
            }
            let ready_timeout = Duration::from_secs(if p.engine == "chatgpt" && self.store.with(|s| s.chatgpt_auto_switch) { 45 } else if matches!(p.engine.as_str(), "gemini" | "eleven_realtime") { 25 } else { 12 });
            if let Err(e) = x.ready(ready_timeout) {
                if self.st.lock().unwrap().aborted {
                    return Err(None);
                }
                log::info!("разговор не открылся: {e}");
                x.dialog().finish_turn(&format!("разговор не открылся: {}", short(&e)));
                let vpn_blocked = matches!(self.proxy.route(provider_id), crate::vpn::Route::Blocked(_));
                let failure = x.last_failure().unwrap_or_else(|| {
                    crate::voice_error::classify(provider_id, crate::voice_error::Stage::Connect, &e, None, vpn_blocked)
                });
                return Err(Some(failure));
            }
            if let Err(e) = self.start_voice(&*x) {
                x.dialog().finish_turn(&format!("динамик: {e}"));
                return Err(Some(crate::voice_error::classify(
                    provider_id,
                    crate::voice_error::Stage::Audio,
                    &e,
                    None,
                    false,
                )));
            }
            *out = x.take_audio();
            *ready_at = Instant::now();
            if p.engine == "gemini" {
                log::info!("Gemini: разговор готов за {:.2} с", opening_at.elapsed().as_secs_f64());
            } else if p.engine == "eleven_realtime" {
                log::info!("ElevenLabs: разговор готов за {:.2} с", opening_at.elapsed().as_secs_f64());
            }
            x.dialog().touch();
            self.leds.set(Mode::Listening);
            Ok(())
        };
        let close = |sess: &Option<Arc<dyn Session>>| {
            if let Some(x) = sess {
                x.close();
            }
        };
        if let Err(failure) = open(&mut sess, &mut out, &mut ready_at) {
            let (aborted, end_reason) = {
                let st = self.st.lock().unwrap();
                (st.aborted, st.end_reason)
            };
            events.ended(if aborted { end_reason.unwrap_or("stop") } else { "error" });
            self.player.stop(true);
            close(&sess);
            return failure;
        }
        if !sure || by_word {
            events.listening("ready", None);
        }
        let x = sess.clone().unwrap();
        let out = out.unwrap();
        let mut tick = Instant::now();
        loop {
            let received = out.recv_timeout(Duration::from_millis(20));
            let waiting_for_audio = matches!(&received, Err(RecvTimeoutError::Timeout));
            if x.dialog().take_stop_all() {
                self.stop_voice("голосовая команда «стоп»");
                events.ended("stop");
                return None;
            }
            match received {
                Err(RecvTimeoutError::Disconnected) => {
                    self.player.stop(true);
                    let (st_aborted, st_end_reason) = {
                        let st = self.st.lock().unwrap();
                        (st.aborted, st.end_reason)
                    };
                    let aborted = st_aborted || x.dialog().close_requested();
                    if aborted {
                        let reason = if x.dialog().stop_requested() {
                            "stop"
                        } else if x.dialog().close_requested() && !st_aborted {
                            "command"
                        } else {
                            st_end_reason.unwrap_or("stop")
                        };
                        events.ended(reason);
                        x.dialog().finish_turn("");
                        close(&sess);
                        return None;
                    }
                    if let Some(failure) = x.last_failure() {
                        events.ended("error");
                        x.dialog().finish_turn(&failure.detail);
                        close(&sess);
                        return Some(failure);
                    }
                    if !answered && (user_spoke || x.dialog().heard_input_since(opening_at) || x.dialog().user_turns() > 0) {
                        events.ended("error");
                        let failure = crate::voice_error::classify(
                            provider_id,
                            crate::voice_error::Stage::Stream,
                            "Голосовое соединение неожиданно закрылось",
                            None,
                            false,
                        );
                        x.dialog().finish_turn(&failure.detail);
                        close(&sess);
                        return Some(failure);
                    }
                    events.ended(if x.dialog().stop_requested() { "stop" } else { "stop" });
                    x.dialog().finish_turn("");
                    close(&sess);
                    return None;
                }
                Err(RecvTimeoutError::Timeout) => {}
                Ok(pcm) => {
                    if !x.dialog().muted() {
                        let is_loud = loud(&pcm);
                        if !self.player.playing() && is_loud {
                            let _ = self.start_voice(&*x); // после перебивания плеер был остановлен
                        }
                        let wrote = self.player.write_live(&pcm).is_ok();
                        if wrote {
                            let now = Instant::now();
                            if p.engine == "gemini" || p.is_classic() {
                                self.st.lock().unwrap().echo.played(now, &pcm, x.rate());
                            }
                            if is_loud {
                                let mut st = self.st.lock().unwrap();
                                if !speaking || st.playback_started_at.is_none() {
                                    st.playback_started_at = Some(now);
                                }
                                let chunk_dur = Duration::from_secs_f64(pcm.len() as f64 / x.rate().max(1) as f64);
                                st.playback_ends_at = Some(st.playback_ends_at.map_or(now, |end| end.max(now)) + chunk_dur);
                            }
                        }
                        if is_loud {
                            answered = true;
                            if p.single_reply {
                                x.dialog().block_followups();
                            }
                            if p.engine == "gemini" && last_voice.is_none() {
                                log::info!("Gemini: первый голос через {:.2} с от открытия разговора", opening_at.elapsed().as_secs_f64());
                            }
                            last_voice = Some(Instant::now());
                        }
                        self.leds.level(peak(&pcm) / 9000.0);
                        if is_loud && !speaking {
                            speaking = true;
                            self.leds.set(Mode::Speaking);
                            events.speaking_start();
                        } else if !is_loud && speaking {
                            let drained = playback_drained(self.st.lock().unwrap().playback_ends_at, Instant::now());
                            if drained {
                                {
                                    let mut st = self.st.lock().unwrap();
                                    st.playback_started_at = None;
                                    st.playback_ends_at = None;
                                }
                                speaking = false;
                                x.dialog().touch();
                                events.speaking_end(false);
                                if !x.dialog().followups_blocked() {
                                    self.leds.set(Mode::Listening);
                                    events.listening("after_reply", None);
                                }
                            }
                        }
                    }
                }
            }
            if x.interrupted() {
                if speaking {
                    let muted = self.st.lock().unwrap().echo.muted(Instant::now());
                    log::info!(
                        "разговор: модель сама замолчала — услышала перебивание (микрофон в этот момент {})",
                        if muted { "закрыт от эха" } else { "открыт" }
                    );
                }
                while out.try_recv().is_ok(){}
                self.player.stop(true);
                let mut st = self.st.lock().unwrap();
                st.echo.stopped_with_tail(Instant::now(), INTERRUPT_ECHO_TAIL);
                st.playback_started_at = None;
                st.playback_ends_at = None;
                drop(st);
                if speaking {
                    speaking = false;
                    events.speaking_end(true);
                }
                self.leds.set(Mode::Listening);
                events.listening("interrupt", None);
            }
            if x.dialog().close_requested() || stop_session_flag.load(Ordering::SeqCst) {
                let is_stop = x.dialog().stop_requested() || stop_session_flag.load(Ordering::SeqCst);
                if is_stop {
                    log::info!("разговор: остановлен по просьбе пользователя");
                    events.ended("stop");
                } else {
                    log::info!("разговор: музыка включена — закрываю разговор");
                    events.ended("command");
                }
                self.player.stop(true);
                x.dialog().finish_turn("");
                close(&sess);
                return None;
            }
            if close_after_flag.load(Ordering::SeqCst) || x.dialog().close_after_reply_requested() {
                let armed = *close_armed_at.get_or_insert_with(Instant::now);
                let wait = if x.dialog().is_turn_complete() {
                    Duration::from_millis(300)
                } else {
                    Duration::from_millis(800)
                };
                let done_speaking = !speaking && last_voice.is_some_and(|t| t >= armed && t.elapsed() >= wait);
                let turn_done_silent = !speaking && x.dialog().is_turn_complete() && armed.elapsed() >= Duration::from_secs(3);
                if done_speaking
                    || turn_done_silent
                    || (!speaking && armed.elapsed() >= Duration::from_secs(8))
                    || armed.elapsed() >= Duration::from_secs(20)
                {
                    log::info!("разговор: завершён после подтверждения инструмента");
                    events.ended("command");
                    self.player.finish(Duration::from_secs(3));
                    x.dialog().finish_turn("");
                    close(&sess);
                    return None;
                }
            }
            if tick.elapsed() < Duration::from_millis(100) {
                continue;
            }
            tick = Instant::now();
            if speaking
                && self.st.lock().unwrap().playback_ends_at.is_some_and(|end| Instant::now() >= end + PLAYBACK_TAIL_GRACE)
            {
                let mut st = self.st.lock().unwrap();
                st.playback_started_at = None;
                st.playback_ends_at = None;
                drop(st);
                speaking = false;
                x.dialog().touch();
                events.speaking_end(false);
                if !x.dialog().followups_blocked() {
                    self.leds.set(Mode::Listening);
                    events.listening("after_reply", None);
                }
            }
            if x.dialog().heard_input_since(opening_at) || x.dialog().user_turns() > 0 {
                user_spoke = true;
            }
            let (stopped, end_reason) = {
                let st = self.st.lock().unwrap();
                (st.aborted || !st.live.as_ref().is_some_and(|l| same(l, &x)), st.end_reason)
            };
            if stopped {
                events.ended(end_reason.unwrap_or("stop"));
                self.player.stop(true);
                x.dialog().finish_turn("");
                close(&sess);
                return None;
            }
            let working = x.dialog().delegations() > 0;
            if working && !was_working && !speaking {
                if self.leds.phase() == Mode::Listening {
                    self.leds.set(Mode::Thinking);
                }
                if !x.handles_commands() {
                    let (_, t, _) = x.dialog().utterance();
                    events.thinking(if t.is_empty() { None } else { Some(t.as_str()) });
                }
            } else if !working && was_working && !speaking && self.leds.phase() == Mode::Thinking {
                self.leds.set(Mode::Listening);
                events.listening("resume", None);
            }
            was_working = working;
            if !speaking {
                self.leds.keep_alive();
            }
            if session_stuck_silent(
                by_word,
                answered,
                speaking,
                x.dialog().delegations(),
                x.dialog().user_turns(),
                ready_at.elapsed(),
                last_voice.map(|t| t.elapsed()),
            ) {
                log::info!("разговор: нет ответа модели — закрываю сессию");
                events.ended("error");
                self.player.stop(true);
                x.dialog().finish_turn("");
                close(&sess);
                return None;
            }
            // разговор открыт сразу по слову, а человек так ничего и не сказал — слово сработало зря
            if by_word && checked == 0 && x.dialog().user_turns() == 0
                && ready_at.elapsed() > Duration::from_secs(5)
                && !last_voice.is_some_and(|t| t > ready_at)
                && !x.dialog().heard_input_since(opening_at)
            {
                log::info!("Джарвис: ложное срабатывание (никто ничего не сказал) — молчу");
                events.ended("false_wake");
                self.player.stop(true);
                x.dialog().annotate("ложное срабатывание", "");
                x.dialog().finish_turn("");
                close(&sess);
                return None;
            }
            let (id, text, since) = x.dialog().utterance();
            if id != 0 && (id != checked || text != checked_text) && !x.handles_commands() {
                let command = fastcmd::command_for_phrase(&text, &wake_phrase);
                let is_stop = fastcmd::is_stop(&command);
                let set_alarm_music = crate::music::is_set_current_track_as_alarm(&command);
                let question = (!set_alarm_music)
                    .then(|| fastcmd::clarification(&command))
                    .flatten();
                let schedule = if question.is_some() || (!is_stop && !set_alarm_music && fastcmd::unfinished(&command)) {
                    fastcmd::AliceSchedule::Pending
                } else {
                    fastcmd::alice_schedule(&command)
                };
                if id != pre_checked || text != pre_checked_text {
                    pre_checked = id;
                    pre_checked_text.clone_from(&text);
                    let local_timers = self.store.with(|st| st.native_timers || st.standalone_no_alice);
                    let is_local_vol = crate::speakervol::parse_volume_command(&command).is_some();
                    let should_pre_mute = is_stop
                        || set_alarm_music
                        || (question.is_none()
                            && ((!local_timers && schedule == fastcmd::AliceSchedule::Ready)
                                || crate::bluetooth::parse_bt_command(&command).is_some()
                                || is_local_vol
                                || (local_timers && self.timers.matches_voice(&command, &self.store.now()))));
                    if should_pre_mute {
                        if !pre_muted {
                            x.dialog().mute();
                            self.player.stop(true);
                            pre_muted = true;
                        }
                    } else if pre_muted {
                        x.dialog().unmute();
                        pre_muted = false;
                    }
                }
                let quiet_for = self.st.lock().unwrap().last_loud.map(|time| time.elapsed()).unwrap_or(Duration::MAX);
                if command_settled_ex(schedule, is_stop, x.dialog().user_finalized(), since, quiet_for) {
                    checked = id;
                    checked_text.clone_from(&text);
                    if !is_stop && x.dialog().tool_called_on_turn(id) {
                        if pre_muted {
                            x.dialog().unmute();
                            pre_muted = false;
                        }
                    } else if let Some(question) = question {
                        pre_muted = false;
                        x.dialog().annotate("уточнение", question);
                        x.dialog().finish_turn("");
                        x.dialog().unmute();
                        if let Err(error) = x.say(question) {
                            log::info!("уточнение команды: {error}");
                        }
                    } else {
                        match self.handle_with_phrase(&x, &text, "модель", &wake_phrase, &p) {
                            HandleResult::Pass => {
                                if pre_muted {
                                    x.dialog().unmute();
                                    pre_muted = false;
                                }
                            }
                            HandleResult::Done => {
                                events.ended(if x.dialog().stop_requested() { "stop" } else { "command" });
                                close(&sess);
                                {
                                    let mut st = self.st.lock().unwrap();
                                    st.live = None;
                                    st.playback_started_at = None;
                                    st.playback_ends_at = None;
                                }
                                return None;
                            }
                            HandleResult::DoneSay(answer) => {
                                let (aborted, end_reason) = {
                                    let mut st = self.st.lock().unwrap();
                                    let aborted = st.aborted || self.speech_epoch.load(Ordering::SeqCst) != converse_epoch;
                                    let reason = st.end_reason;
                                    st.live = None;
                                    st.playback_started_at = None;
                                    st.playback_ends_at = None;
                                    (aborted, reason)
                                };
                                if aborted {
                                    events.ended(end_reason.unwrap_or("stop"));
                                    close(&sess);
                                    return None;
                                }
                                log::info!("Джарвис: ответ «{}»", crate::plugins::clip(&answer, 200));
                                if let Some(sample) = self.cached_say_reply(&p, &answer) {
                                    if let Some(s) = sess.take() {
                                        std::thread::spawn(move || s.close());
                                    }
                                    let t0 = Instant::now();
                                    let mut interrupted_say = false;
                                    match self.play_cached_say(&sample, converse_epoch) {
                                        Ok(()) => {
                                            log::info!("Джарвис: ответ из кеша за {:.2} с", t0.elapsed().as_secs_f64());
                                        }
                                        Err(err) => {
                                            log::info!("озвучка: {err}");
                                            interrupted_say = err == INTERRUPTED;
                                            if !interrupted_say {
                                                self.earcon(true);
                                            }
                                        }
                                    }
                                    let end_reason = {
                                        let st = self.st.lock().unwrap();
                                        if st.aborted {
                                            st.end_reason.unwrap_or("stop")
                                        } else if interrupted_say {
                                            "stop"
                                        } else {
                                            "command"
                                        }
                                    };
                                    events.ended(end_reason);
                                    return None;
                                }
                                self.leds.set(Mode::Thinking);
                                x.dialog().unmute();
                                let open_res = self.play_said_on_open(&*x, &out, &p, &answer, last_voice, converse_epoch);
                                close(&sess);
                                let mut interrupted_say = false;
                                if let Err(err) = open_res {
                                    if err == INTERRUPTED {
                                        log::info!("озвучка: {err}");
                                        interrupted_say = true;
                                    } else {
                                        log::info!("озвучка в текущей сессии: {err} — открываю отдельную");
                                        if let Err(e2) = self.say_aloud_with_profile(&answer, Duration::from_secs(18), Some(&p.id), false) {
                                            log::info!("озвучка: {e2}");
                                            interrupted_say = e2 == INTERRUPTED;
                                            if !interrupted_say {
                                                self.earcon(true);
                                            }
                                        }
                                    }
                                }
                                let end_reason = {
                                    let st = self.st.lock().unwrap();
                                    if st.aborted {
                                        st.end_reason.unwrap_or("stop")
                                    } else if interrupted_say {
                                        "stop"
                                    } else {
                                        "command"
                                    }
                                };
                                events.ended(end_reason);
                                return None;
                            }
                        }
                    }
                }
            }
            let reply_complete = x.dialog().is_turn_complete() && x.dialog().user_turns() > 0;
            if p.single_reply && (reply_complete || x.dialog().responding_to_user()) {
                x.dialog().block_followups();
            }
            // Gemini and Classic signal turn completion. Some other engines only supply audio.
            let reply_finished = reply_complete || (p.engine != "gemini" && !p.is_classic());
            let single_reply_finished = p.single_reply && reply_finished && waiting_for_audio && !speaking && !working
                && single_reply_drained(reply_complete, last_voice.map(|at| at.elapsed()));
            if single_reply_finished || (!speaking && x.dialog().idle(idle)) {
                if single_reply_finished {
                    log::info!("разговор: один ответ — снова жду слово активации");
                } else {
                    log::info!("разговор: тишина {idle:.0} с — окончен");
                }
                events.ended(if single_reply_finished { "single_reply" } else { "idle" });
                self.player.finish(Duration::from_secs(3));
                x.dialog().finish_turn("");
                close(&sess);
                return None;
            }
        }
    }

    /// Законченная фраза человека: «стоп», команды плагинов, Алисе и умному дому — сами, без модели.
    #[cfg_attr(not(test), allow(dead_code))]
    fn handle(&self, x: &Arc<dyn Session>, text: &str, from: &str) -> HandleResult {
        let p = self.store.get().active_profile();
        self.handle_with_phrase(x, text, from, &self.listener.phrase(), &p)
    }

    fn handle_with_phrase(
        &self,
        x: &Arc<dyn Session>,
        text: &str,
        from: &str,
        wake_phrase: &str,
        profile: &Profile,
    ) -> HandleResult {
        let cmd = fastcmd::command_for_phrase(text, wake_phrase);
        let quiet = || {
            x.dialog().mute();
            self.player.stop(true);
        };
        let note = |route: &str, answer: &str| {
            x.dialog().annotate(route, answer);
            if x.dialog().turn_text().is_empty() {
                x.dialog().set_text(text);
            }
            x.dialog().finish_turn("");
        };
        if fastcmd::is_stop(&cmd) {
            if self.alarm_requires_button() {
                x.dialog().mute();
                log::info!("Джарвис: «{text}» — будильник выключается только кнопкой паузы на колонке");
                note("таймер", crate::timers::ALARM_BUTTON_ONLY_REPLY);
                return HandleResult::Done;
            }
            if fastcmd::is_stop_all(&cmd) {
                self.stop_voice("голосовая команда «стоп»");
            } else {
                quiet();
                if self.dismiss_timer(from) {
                    note("таймер", "Сигнал выключен.");
                    return HandleResult::Done;
                }
            }
            log::info!("Джарвис: «{text}» — остановка ({from})");
            x.dialog().request_stop();
            note("стоп", "");
            return HandleResult::Done;
        }
        if self.store.with(|s| s.profiles.len() > 1)
            && let Some(target) = fastcmd::profile_switch_target(&cmd)
        {
            let answer = match self.tools.switch_profile(&target) {
                Ok(answer) | Err(answer) => answer,
            };
            quiet();
            note("профиль", &answer);
            return HandleResult::DoneSay(answer);
        }
        if let Some((id, answer)) = self.rt.block_on(self.host.voice_prefix_command(&cmd)) {
            quiet();
            note(&id, &answer);
            return HandleResult::DoneSay(answer);
        }
        if crate::music::is_set_current_track_as_alarm(&cmd) {
            let answer = self.rt.block_on(crate::music::set_current_track_as_default_alarm(
                &self.music,
                &self.host,
                &self.store,
                &self.data,
            ));
            quiet();
            log::info!("Джарвис: «{text}» → будильник по умолчанию ({from})");
            note("будильник", &answer);
            return HandleResult::DoneSay(answer);
        }
        if fastcmd::youtube_request(&cmd)
            || (crate::music::parse_play_intent(&cmd).is_some()
                && self.host.has_music_provider())
        {
            return HandleResult::Pass;
        }
        let rt = &self.rt;
        if !(self.alarm_blocks_voice() && self.is_alarm_streaming())
            && let Some(answer) = rt.block_on(self.music.control(&self.host, &cmd))
        {
            quiet();
            note("музыка", &answer);
            return HandleResult::DoneSay(answer);
        }
        let (outcome, by) = rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(20), self.host.command_outcome_detail(&cmd, None))
                .await
                .ok()
                .unwrap_or((crate::plugins::CommandOutcome::None, None))
        });
        match outcome {
            crate::plugins::CommandOutcome::Handled(answer) => {
                // музыкальный плагин мог сам включить музыку: карточка, пауза и Алиса следуют за ним (#58)
                if let Some((id, state)) = by
                    && self.host.music_provider(&id).is_some()
                {
                    let music = self.music.clone();
                    let host = self.host.clone();
                    rt.spawn(async move { music.adopt_from_command(&host, &id, state).await });
                }
                quiet();
                log::info!("Джарвис: «{text}» → плагин ({from})");
                note("плагин", &answer);
                if !answer.trim().is_empty() {
                    return HandleResult::DoneSay(answer);
                }
                self.earcon(true);
                return HandleResult::Done;
            }
            crate::plugins::CommandOutcome::Passthrough => {
                log::info!("Джарвис: «{text}» → passthrough к модели ({from})");
                return HandleResult::Pass;
            }
            crate::plugins::CommandOutcome::None => {}
        }
        if let Some(on) = crate::bluetooth::parse_bt_command(&cmd) {
            quiet();
            let answer = if on {
                match crate::bluetooth::enable_pairing(None) {
                    Ok(msg) => {
                        self.leds.flash_bluetooth();
                        msg
                    }
                    Err(e) => {
                        self.leds.flash_error();
                        format!("Bluetooth: {e}")
                    }
                }
            } else {
                crate::bluetooth::disable().unwrap_or_else(|e| format!("Bluetooth: {e}"))
            };
            note("Bluetooth", &answer);
            return HandleResult::DoneSay(answer);
        }
        let s_snap = self.store.get();
        if s_snap.native_timers || s_snap.standalone_no_alice {
            let now = s_snap.now();
            let was_ringing = self.timers.is_ringing();
            let default_dismiss = if s_snap.alarm_button_only {
                crate::timers::DismissMode::Button
            } else {
                crate::timers::DismissMode::Both
            };
            if let Some(answer) = self.timers.handle_voice_with(&cmd, &now, default_dismiss) {
                if was_ringing && self.alarm_blocks_voice() {
                    x.dialog().mute();
                    log::info!("Джарвис: «{text}» → таймеры ({from})");
                    note("таймер", &answer);
                    return HandleResult::Done;
                }
                quiet();
                if was_ringing && !self.timers.is_ringing() {
                    self.stop_alarm_stream();
                    self.player.interrupt_now();
                    self.leds.set(Mode::Off);
                }
                log::info!("Джарвис: «{text}» → таймеры ({from})");
                note("таймер", &answer);
                if was_ringing && !self.timers.is_ringing() {
                    return HandleResult::Done;
                }
                return HandleResult::DoneSay(answer);
            }
        }
        if let Some(va) = crate::speakervol::parse_volume_command(&cmd) {
            quiet();
            match va {
                crate::speakervol::VolumeAction::Mute(m) => {
                    let _ = crate::speakervol::set_mute(m);
                    self.leds.set_muted(m);
                }
                crate::speakervol::VolumeAction::Set(lvl) => {
                    if let Err(error) = crate::speakervol::set_alice_volume(lvl) {
                        log::warn!("громкость: не удалось выставить уровень {lvl}: {error}");
                        let answer = "Не удалось изменить громкость.";
                        note("громкость", answer);
                        return HandleResult::DoneSay(answer.into());
                    }
                    log::info!("громкость: команда выставить уровень {lvl} ({from})");
                    self.leds.flash_volume(lvl);
                }
                crate::speakervol::VolumeAction::Step(d) => {
                    // тот же шаг мог уже сделать встроенный распознаватель — второй раз не шагаем
                    let next = if crate::speakervol::claim_step(d) {
                        crate::speakervol::step_volume(d)
                    } else {
                        crate::speakervol::speaker_volume().unwrap_or(5)
                    };
                    self.leds.flash_volume(next);
                }
            }
            note("громкость", "");
            self.play_sound(crate::sounds::Sound::Volume);
            return HandleResult::Done;
        }
        if let Some(matched) = self.match_ha_phrase(&cmd) {
            let epoch = self.speech_epoch.load(Ordering::SeqCst);
            if !self.claim_ha_phrase(epoch, true) {
                return HandleResult::Done;
            }
            *self.phrase_spot.lock().unwrap() = None;
            quiet();
            self.st.lock().unwrap().live = None;
            self.player.stop(true);
            let t0 = Instant::now();
            match rt.block_on(self.tools.ha_run_phrase(&matched)) {
                Ok((speech, feedback)) => {
                    log::info!(
                        "Джарвис: «{text}» → Home Assistant, сценарий ({:.2} с, {from}){}",
                        t0.elapsed().as_secs_f64(),
                        if speech.is_empty() { String::new() } else { format!(": {speech}") }
                    );
                    note("Home Assistant", if speech.is_empty() { "Сценарий запущен." } else { &speech });
                    if !feedback && !self.saying.load(Ordering::Relaxed) {
                        self.iot_earcon(&cmd, true);
                    }
                }
                Err(err) => {
                    log::info!("Джарвис: «{text}» — сценарий HA не сработал ({err})");
                    self.leds.flash_error();
                    self.iot_earcon(&cmd, false);
                    note("Home Assistant", &err);
                }
            }
            return HandleResult::Done;
        }
        if let Some(answer) = rt.block_on(self.tools.ha_vacuum(&cmd)) {
            quiet();
            note("Home Assistant", &answer);
            return HandleResult::DoneSay(answer);
        }
        let t0 = Instant::now();
        let silent_tts = profile.is_classic() && profile.effective_tts_engine() == "none";
        if let Some(r) = rt.block_on(self.tools.fast_local_smart_home(&cmd)) {
            quiet();
            log::info!("Джарвис: «{text}» → {} ({:.2} с, {from})", r.route, t0.elapsed().as_secs_f64());
            note(r.route, &r.answer);
            if !r.ok {
                self.leds.flash_error();
            }
            if r.ok && r.silent {
                self.iot_earcon(&cmd, true);
                return HandleResult::Done;
            }
            if silent_tts {
                self.earcon(r.ok);
                return HandleResult::Done;
            }
            return HandleResult::DoneSay(r.answer);
        }
        if !s_snap.standalone_no_alice {
            // таймеры, будильники, напоминания, музыка — умеет только штатная Алиса; команды умного дома
            // отдаём ей, если так выбрано в настройках
            let schedule = fastcmd::alice_schedule(&cmd);
            let mut to_alice = fastcmd::alice_skill_for_opts(
                &cmd,
                crate::music::allow_alice_music(
                    &self.host.music_providers(),
                    s_snap.use_home("yandexmusic"),
                    &cmd,
                ),
                !s_snap.native_timers,
            );
            let mut home_to_alice = false;
            if to_alice.is_none() && s_snap.use_home("alice") {
                to_alice = rt.block_on(self.tools.home_command(&cmd));
                home_to_alice = to_alice.is_some();
            }
            if let Some(a) = to_alice {
                quiet();
                match alice::text(&a, false) {
                    Ok(()) => {
                        log::info!("Джарвис: «{a}» → Алисе ({from}, {:.2} с)", t0.elapsed().as_secs_f64());
                        note("умный дом → Алиса", &format!("передал Алисе: «{a}»"));
                        if home_to_alice {
                            self.iot_earcon(&cmd, true);
                        }
                        return HandleResult::Done;
                    }
                    Err(e) if schedule == fastcmd::AliceSchedule::Ready => {
                        note("уточнение", &format!("Не удалось передать Алисе: {e}"));
                        x.dialog().unmute();
                        let _ = x.say("Не удалось передать команду Алисе.");
                        return HandleResult::Pass;
                    }
                    Err(e) => log::info!("Алиса: {e} — выполняю сам"),
                }
            }
        }
        if s_snap.use_home("yandex")
            && let Some(r) = rt.block_on(self.tools.fast(&cmd))
        {
            quiet();
            log::info!("Джарвис: быстрая команда «{text}» → {} (Яндекс {:.2} с, {from})", r.answer, t0.elapsed().as_secs_f64());
            note("умный дом (быстро)", &r.answer);
            if !r.ok {
                self.leds.flash_error();
            }
            if r.ok && r.silent {
                self.iot_earcon(&cmd, true);
                return HandleResult::Done;
            }
            if silent_tts {
                self.earcon(r.ok);
                return HandleResult::Done;
            }
            return HandleResult::DoneSay(r.answer);
        }
        HandleResult::Pass
    }

    /// Сказать вслух просьбу плагина. Пока идёт разговор — не перебиваем его.
    pub fn say_text(&self, text: &str) {
        if self.talking() {
            log::info!("плагин просит сказать «{}» — идёт разговор, пропускаю", crate::plugins::clip(text, 120));
            return;
        }
        (self.say_hook())(text.to_string());
    }

    pub async fn offer_next(self: Arc<Self>, id: String) {
        if self.talking() || self.music.playing() { return; }
        let epoch = self.speech_epoch.load(Ordering::SeqCst);
        let result = self.music.call(&self.host, "related", serde_json::json!({"expected":id})).await;
        let Ok(serde_json::Value::String(answer)) = result else { return };
        if answer.is_empty() || self.talking() || self.music.playing()
            || self.speech_epoch.load(Ordering::SeqCst) != epoch { return; }
        self.journal.note("следующий ролик", "ролик закончился", &answer);
        let _ = tokio::task::spawn_blocking(move || self.say_text(&answer)).await;
    }

    /// Озвучка короткого ответа (плагины, команды, музыка); не вышло — звуком «готово».
    fn say_hook(&self) -> impl Fn(String) + '_ {
        move |answer: String| {
            log::info!("Джарвис: ответ «{}»", crate::plugins::clip(&answer, 200));
            if let Err(e) = self.say_aloud(&answer, Duration::from_secs(18)) {
                log::info!("озвучка: {e}");
                if e != INTERRUPTED {
                    self.earcon(true);
                }
            }
        }
    }

    fn open_say_session(&self, s: &Settings, p: &Profile, instructions: &str) -> Arc<dyn Session> {
        if p.is_classic() {
            crate::classic_voice::Classic::open_with(
                &self.rt,
                self.host.clone(),
                self.tools.clone(),
                Arc::new(Journal::default()),
                s.clone(),
                p.clone(),
                instructions.into(),
                self.listener.phrase(),
                Some(self.gemini_pool.clone()),
                Some(self.proxy.clone()),
                f32::from_bits(self.input_bg_bits.load(Ordering::Relaxed)),
            )
        } else if ["", "live", "openai", "gemini", "grok", "eleven_realtime"].contains(&p.engine.as_str()) {
            crate::cloud_voice::Voice::open_with(
                &self.rt,
                self.host.clone(),
                None,
                Arc::new(Journal::default()),
                s.clone(),
                p.clone(),
                instructions.into(),
                crate::cloud_voice::VoiceOptions {
                    gemini_pool: Some(self.gemini_pool.clone()),
                    store: Some(self.store.clone()),
                    proxy: Some(self.proxy.clone()),
                    allow_failover: true,
                    eleven_fallbacks: Vec::new(),
                },
            )
        } else {
            chatgpt::ChatGptSession::open(
                &self.rt,
                chatgpt::Open {
                    host: self.host.clone(),
                    voice: p.voice.clone(),
                    thread: serde_json::Value::Null,
                    instructions: instructions.into(),
                    brain: None,
                    journal: Arc::new(Journal::default()),
                    memory: None,
                    proxy: Some(self.proxy.clone()),
                },
            )
        }
    }

    pub fn ha_phrase_cache_path(&self, profile: &Profile, phrase: &str) -> Option<PathBuf> {
        let trimmed = phrase.trim();
        if trimmed.is_empty() || trimmed.chars().count() > HA_PHRASE_MAX_CHARS {
            return None;
        }
        let key_profile = say_cache_key_profile(profile);
        Some(
            self.data
                .join("ha-phrases")
                .join(voice_preview::stable_sample_name(&key_profile, &format!("ha-phrase/v1/{trimmed}"))),
        )
    }

    pub fn valid_ha_cache_file(name: &str) -> bool {
        let Some(stem) = name.strip_suffix(".pcm") else {
            return false;
        };
        !stem.is_empty() && stem.len() <= 120 && stem.bytes().all(|b| b.is_ascii_hexdigit())
    }

    pub fn ha_phrase_cache_filename(&self, profile: &Profile, phrase: &str) -> Option<String> {
        self.ha_phrase_cache_path(profile, phrase)?
            .file_name()?
            .to_str()
            .map(str::to_string)
    }

    fn cached_ha_phrase_file(&self, filename: &str) -> Option<voice_preview::Sample> {
        if !Self::valid_ha_cache_file(filename) {
            return None;
        }
        let path = self.data.join("ha-phrases").join(filename);
        voice_preview::Sample::read(&path).filter(|s| valid_say_sample(s, HA_PHRASE_MAX_MS))
    }

    pub fn ha_phrase_file_info(&self, filename: &str) -> Option<(u64, u64)> {
        let sample = self.cached_ha_phrase_file(filename)?;
        let duration_ms = (sample.pcm.len() as u128 * 1000 / sample.rate as u128) as u64;
        let path = self.data.join("ha-phrases").join(filename);
        let bytes = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        Some((duration_ms, bytes))
    }

    pub fn delete_ha_phrase_file(&self, filename: &str) -> bool {
        if !Self::valid_ha_cache_file(filename) {
            return false;
        }
        std::fs::remove_file(self.data.join("ha-phrases").join(filename)).is_ok()
    }

    fn pinned_ha_phrase_files(&self) -> std::collections::HashSet<std::ffi::OsString> {
        let s = self.store.get();
        let mut keep = std::collections::HashSet::new();
        for ph in &s.ha_phrases {
            if Self::valid_ha_cache_file(&ph.cache_file) {
                keep.insert(std::ffi::OsString::from(&ph.cache_file));
            }
            let prof = if ph.profile_id.trim().is_empty() {
                Some(s.active_profile())
            } else {
                s.find_profile(&ph.profile_id)
            };
            if let Some(p) = prof
                && let Some(path) = self.ha_phrase_cache_path(&p, &ph.text)
                && let Some(name) = path.file_name()
            {
                keep.insert(name.to_os_string());
            }
        }
        keep
    }

    /// Воспроизвести заранее закешированный файл из `ha-phrases/` напрямую (без сети и без профиля).
    /// Возвращает `Ok(true)`, если файл найден и воспроизведён, `Ok(false)` если файла нет.
    pub fn play_cached_ha_file(&self, filename: &str) -> Result<bool, String> {
        let Some(sample) = self.cached_ha_phrase_file(filename) else {
            return Ok(false);
        };
        if self.saying.compare_exchange(false, true, Ordering::SeqCst, Ordering::Relaxed).is_err() {
            return Err(INTERRUPTED.into());
        }
        struct Speaking<'a>(&'a AtomicBool);
        impl Drop for Speaking<'_> { fn drop(&mut self) { self.0.store(false, Ordering::SeqCst); } }
        let _speaking = Speaking(&self.saying);
        self.refresh_smart_gain();
        let epoch = self.speech_epoch.load(Ordering::SeqCst);
        self.play_cached_say(&sample, epoch)?;
        Ok(true)
    }

    pub fn ha_phrase_cache_info(&self, profile: &Profile, phrase: &str) -> Option<(u64, u64)> {
        let path = self.ha_phrase_cache_path(profile, phrase)?;
        let sample = voice_preview::Sample::read(&path)
            .filter(|s| valid_say_sample(s, HA_PHRASE_MAX_MS))?;
        let duration_ms = (sample.pcm.len() as u128 * 1000 / sample.rate as u128) as u64;
        let bytes = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
        Some((duration_ms, bytes))
    }

    pub fn delete_ha_phrase_cache(&self, profile: &Profile, phrase: &str) -> bool {
        let Some(path) = self.ha_phrase_cache_path(profile, phrase) else {
            return false;
        };
        std::fs::remove_file(path).is_ok()
    }

    fn cached_ha_phrase(&self, profile: &Profile, phrase: &str) -> Option<voice_preview::Sample> {
        let path = self.ha_phrase_cache_path(profile, phrase)?;
        voice_preview::Sample::read(&path).filter(|s| valid_say_sample(s, HA_PHRASE_MAX_MS))
    }

    pub(crate) fn store_ha_phrase_cache(&self, profile: &Profile, phrase: &str, rate: usize, boost: f64, pcm: &[i16]) {
        let Some(path) = self.ha_phrase_cache_path(profile, phrase) else {
            return;
        };
        let mut trimmed = trim_recorded_say_pcm(pcm, rate);
        if trimmed.is_empty() {
            trimmed = pcm.to_vec();
        }
        let sample = voice_preview::Sample { rate, boost, pcm: trimmed };
        if !valid_say_sample(&sample, HA_PHRASE_MAX_MS) {
            return;
        }
        let Some(dir) = path.parent() else { return };
        if std::fs::create_dir_all(dir).is_err() {
            return;
        }
        if crate::settings::write_atomic(&path, &sample.encode(), 0o600).is_ok() {
            let keep = self.pinned_ha_phrase_files();
            voice_preview::prune_keeping(dir, &path, &keep, HA_PHRASE_CACHE_BUDGET);
        }
    }

    /// Тихая генерация и сохранение заготовленной фразы HA в кеш без воспроизведения через динамик.
    pub fn synthesize_ha_phrase(
        &self,
        profile: &Profile,
        phrase: &str,
        force: bool,
        limit: Duration,
    ) -> Result<bool, String> {
        let trimmed = phrase.trim();
        if trimmed.is_empty() || trimmed.chars().count() > HA_PHRASE_MAX_CHARS {
            return Err(format!("Фраза должна быть от 1 до {HA_PHRASE_MAX_CHARS} символов"));
        }
        if !force && self.cached_ha_phrase(profile, trimmed).is_some() {
            return Ok(true);
        }
        let s = self.store.get();
        if profile.is_classic() && profile.effective_tts_engine() == "none" {
            return Err("У выбранного ассистента отключена озвучка".into());
        }
        if profile.is_classic() && profile.effective_tts_engine() == "alice" {
            return Err("Штатная Алиса произносит фразы на колонке и не отдаёт аудиофайл для кеша".into());
        }
        let missing = tts_missing(&self.host, &s, profile);
        if !missing.is_empty() {
            return Err(missing);
        }
        const READ_ALOUD: &str = "Ты озвучиваешь готовый текст. На пришедший текст сразу, коротко и дословно произнеси вслух ровно эту фразу, ничего не добавляя и не комментируя, и сразу замолчи.";
        let sess = self.open_say_session(&s, profile, READ_ALOUD);
        let ready = sess.ready(Duration::from_secs(12));
        if let Err(err) = ready {
            sess.close();
            return Err(err);
        }
        let Some(out) = sess.take_audio() else {
            sess.close();
            return Err("Голосовой движок не открыл аудио".into());
        };
        let res = voice_preview::capture_phrase(&*sess, &out, trimmed, limit, &|| false, false);
        sess.close();
        let captured = res?;
        let mut trimmed_pcm = trim_recorded_say_pcm(&captured.pcm, captured.rate);
        if trimmed_pcm.is_empty() {
            trimmed_pcm = captured.pcm;
        }
        let sample = voice_preview::Sample {
            rate: captured.rate,
            boost: captured.boost,
            pcm: trimmed_pcm,
        };
        if !valid_say_sample(&sample, HA_PHRASE_MAX_MS) {
            return Err("Записанная фраза вышла пустой или длиннее 20 секунд".into());
        }
        let path = self.ha_phrase_cache_path(profile, trimmed)
            .ok_or_else(|| "Недопустимая длина фразы для кеша".to_string())?;
        let dir = path.parent().ok_or_else(|| "Неверный путь кеша".to_string())?;
        std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
        crate::settings::write_atomic(&path, &sample.encode(), 0o600).map_err(|e| e.to_string())?;
        let keep = self.pinned_ha_phrase_files();
        voice_preview::prune_keeping(dir, &path, &keep, HA_PHRASE_CACHE_BUDGET);
        Ok(false)
    }

    /// Произнести готовый текст голосом выбранного или активного ассистента.
    /// Возвращает `true`, если фраза воспроизведена из локального кеша без запроса к провайдеру.
    pub fn say_aloud_with_profile(
        &self,
        text: &str,
        limit: Duration,
        profile_ref: Option<&str>,
        use_ha_phrase_cache: bool,
    ) -> Result<bool, String> {
        if self.saying.compare_exchange(false, true, Ordering::SeqCst, Ordering::Relaxed).is_err() {
            return Err(INTERRUPTED.into());
        }
        struct Speaking<'a>(&'a AtomicBool);
        impl Drop for Speaking<'_> { fn drop(&mut self) { self.0.store(false, Ordering::SeqCst); } }
        let _speaking = Speaking(&self.saying);
        self.refresh_smart_gain();
        let epoch = self.speech_epoch.load(Ordering::SeqCst);
        let s = self.store.get();
        let p = match profile_ref.map(str::trim).filter(|r| !r.is_empty()) {
            Some(q) => s.find_profile(q).ok_or_else(|| format!("Ассистент «{q}» не найден"))?,
            None => s.active_profile(),
        };
        if use_ha_phrase_cache {
            if let Some(sample) = self.cached_ha_phrase(&p, text) {
                self.play_cached_say(&sample, epoch)?;
                return Ok(true);
            }
        } else if let Some(sample) = self.cached_say_reply(&p, text) {
            self.play_cached_say(&sample, epoch)?;
            return Ok(true);
        }
        if p.is_classic() && p.effective_tts_engine() == "none" {
            let ok = !text.starts_with("Не ") && !text.starts_with("Локальный режим") && !text.starts_with("Ошибка");
            self.earcon(ok);
            return Ok(false);
        }
        let missing = tts_missing(&self.host, &s, &p);
        if !missing.is_empty() {
            return Err(missing);
        }
        if p.is_classic() && p.effective_tts_engine() == "alice" {
            crate::alice::vocalize_reply(text, limit, || self.speech_epoch.load(Ordering::SeqCst) != epoch)?;
            return Ok(false);
        }
        let t0 = Instant::now();
        const READ_ALOUD: &str = "Ты озвучиваешь готовый текст. На пришедший текст сразу, коротко и дословно произнеси вслух ровно эту фразу, ничего не добавляя и не комментируя, и сразу замолчи.";
        let sess = self.open_say_session(&s, &p, READ_ALOUD);
        let max_record_secs = if use_ha_phrase_cache { 21 } else { 5 };
        let res = self.play_said_capture(&*sess, text, limit, t0, epoch, Duration::from_secs(6), max_record_secs);
        sess.close();
        let recorded = res?;
        if !recorded.is_empty() {
            if use_ha_phrase_cache {
                self.store_ha_phrase_cache(&p, text, sess.rate(), sess.out_boost(), &recorded);
            } else {
                self.store_say_cache(&p, text, sess.rate(), sess.out_boost(), &recorded);
            }
        }
        Ok(false)
    }

    /// Произнести готовый текст голосом активного ассистента: отдельный короткий звонок, где модель
    /// только читает текст. Блокирует до конца фразы (не дольше limit). Вызывать не из потоков tokio.
    pub fn say_aloud(&self, text: &str, limit: Duration) -> Result<(), String> {
        self.say_aloud_with_profile(text, limit, None, false).map(|_| ())
    }

    fn clear_say_leds(&self, active: bool) {
        if active && !self.st.lock().unwrap_or_else(|p| p.into_inner()).busy {
            self.leds.set(Mode::Off);
        }
    }

    fn say_cache_path(&self, profile: &Profile, phrase: &str) -> Option<PathBuf> {
        let trimmed = phrase.trim();
        if trimmed.is_empty() || trimmed.chars().count() > SAY_CACHE_MAX_CHARS {
            return None;
        }
        let key_profile = say_cache_key_profile(profile);
        Some(
            self.data
                .join("say-cache")
                .join(voice_preview::stable_sample_name(&key_profile, &format!("say-cache/v1/{trimmed}"))),
        )
    }

    fn cached_say_reply(&self, profile: &Profile, phrase: &str) -> Option<voice_preview::Sample> {
        let path = self.say_cache_path(profile, phrase)?;
        voice_preview::Sample::read(&path).filter(|s| valid_say_sample(s, SAY_CACHE_READ_MAX_MS))
    }

    fn store_say_cache(&self, profile: &Profile, phrase: &str, rate: usize, boost: f64, pcm: &[i16]) {
        let Some(path) = self.say_cache_path(profile, phrase) else {
            return;
        };
        let trimmed = trim_recorded_say_pcm(pcm, rate);
        let sample = voice_preview::Sample { rate, boost, pcm: trimmed };
        if !valid_say_sample(&sample, SAY_CACHE_MAX_MS) {
            return;
        }
        let Some(dir) = path.parent() else { return };
        if std::fs::create_dir_all(dir).is_err() {
            return;
        }
        if crate::settings::write_atomic(&path, &sample.encode(), 0o600).is_ok() {
            voice_preview::prune(dir, &path, SAY_CACHE_BUDGET);
        }
    }

    fn play_cached_say(&self, sample: &voice_preview::Sample, epoch: u64) -> Result<(), String> {
        if self.speech_epoch.load(Ordering::SeqCst) != epoch {
            return Err(INTERRUPTED.into());
        }
        let mut led_guard = SayLedGuard { engine: self, active: false };
        self.player.start(sample.rate).map_err(|e| e.to_string())?;
        self.player.set_boost(sample.boost);
        self.leds.set(Mode::Speaking);
        led_guard.active = true;
        let _ = self.player.write(&vec![0; sample.rate / 10]);
        let chunk_len = (sample.rate / 25).max(1);
        let start = Instant::now();
        let mut sent = 0usize;
        for chunk in sample.pcm.chunks(chunk_len) {
            if self.speech_epoch.load(Ordering::SeqCst) != epoch {
                self.player.stop(true);
                return Err(INTERRUPTED.into());
            }
            if self.player.write(chunk).is_err() && !self.player.playing() {
                self.player.stop(true);
                return Err(INTERRUPTED.into());
            }
            self.leds.level(peak(chunk) / 9000.0);
            sent += chunk.len();
            let target = Duration::from_secs_f64(sent as f64 / sample.rate as f64)
                .saturating_sub(Duration::from_millis(80));
            if let Some(wait) = target.checked_sub(start.elapsed()) {
                std::thread::sleep(wait);
            }
        }
        self.player.finish(Duration::from_secs(3));
        Ok(())
    }

    fn play_said_on_open(
        &self,
        sess: &dyn Session,
        out: &std::sync::mpsc::Receiver<Vec<i16>>,
        profile: &Profile,
        answer: &str,
        last_voice: Option<Instant>,
        epoch: u64,
    ) -> Result<(), String> {
        let was_speaking = last_voice.is_some_and(|t| t.elapsed() < Duration::from_millis(1200));
        let mut saw_pre_loud = false;
        while let Ok(pcm) = out.try_recv() {
            if loud(&pcm) {
                saw_pre_loud = true;
            }
        }
        let prompt = if profile.is_classic()
            || matches!(profile.engine.as_str(), "gemini" | "grok" | "eleven_realtime")
        {
            answer.to_string()
        } else {
            format!("Произнеси вслух коротко и дословно только эту фразу, ничего не добавляя и не комментируя: {answer}")
        };
        let recorded = self.play_said_rx(
            sess,
            out,
            &prompt,
            epoch,
            Instant::now(),
            SayRxOpts {
                limit: Duration::from_secs(10),
                retry_after: Duration::from_millis(3500),
                silence_done: Duration::from_millis(900),
                lead_silence_ms: 100,
                was_speaking,
                saw_pre_loud,
                max_record_secs: 5,
            },
        )?;
        if !was_speaking && !saw_pre_loud && !recorded.is_empty() {
            self.store_say_cache(profile, answer, sess.rate(), sess.out_boost(), &recorded);
        }
        Ok(())
    }

    #[cfg_attr(not(test), allow(dead_code))]
    fn play_said_with(
        &self,
        sess: &dyn Session,
        text: &str,
        limit: Duration,
        t0: Instant,
        epoch: u64,
        retry_after: Duration,
    ) -> Result<(), String> {
        self.play_said_capture(sess, text, limit, t0, epoch, retry_after, 5).map(|_| ())
    }

    fn play_said_capture(
        &self,
        sess: &dyn Session,
        text: &str,
        limit: Duration,
        t0: Instant,
        epoch: u64,
        retry_after: Duration,
        max_record_secs: usize,
    ) -> Result<Vec<i16>, String> {
        sess.ready(Duration::from_secs(10).min(limit))?;
        if self.speech_epoch.load(Ordering::SeqCst) != epoch {
            return Err(INTERRUPTED.into());
        }
        let out = sess.take_audio().ok_or("нет звука")?;
        self.play_said_rx(
            sess,
            &out,
            text,
            epoch,
            t0,
            SayRxOpts {
                limit,
                retry_after,
                silence_done: Duration::from_millis(1200),
                lead_silence_ms: 250,
                was_speaking: false,
                saw_pre_loud: false,
                max_record_secs,
            },
        )
    }

    fn play_said_rx(
        &self,
        sess: &dyn Session,
        out: &std::sync::mpsc::Receiver<Vec<i16>>,
        prompt: &str,
        epoch: u64,
        t0: Instant,
        opts: SayRxOpts,
    ) -> Result<Vec<i16>, String> {
        let mut led_guard = SayLedGuard { engine: self, active: false };
        if self.speech_epoch.load(Ordering::SeqCst) != epoch {
            return Err(INTERRUPTED.into());
        }
        sess.say(prompt)?;
        let say_at = Instant::now();
        let mut gate = StaleAudioGate::new(opts.was_speaking, opts.saw_pre_loud, say_at);
        let mut retried = false;
        let (mut started, mut heard) = (false, false);
        let mut quiet_since = Instant::now();
        let mut recorded = Vec::<i16>::new();
        let mut record_overflow = false;
        let max_record = sess.rate().saturating_mul(opts.max_record_secs.max(1));
        while quiet_since.elapsed() < opts.silence_done || !heard {
            if self.speech_epoch.load(Ordering::SeqCst) != epoch {
                if started {
                    self.player.stop(true);
                }
                return Err(INTERRUPTED.into());
            }
            if t0.elapsed() > opts.limit {
                if started {
                    self.player.stop(true);
                }
                return Err("голос не успел прозвучать".into());
            }
            if !heard && !retried && say_at.elapsed() >= opts.retry_after {
                let _ = sess.say(prompt);
                retried = true;
            }
            match out.recv_timeout(Duration::from_millis(100)) {
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => {
                    if started {
                        self.player.finish(Duration::from_secs(3));
                    }
                    return if heard { Ok(recorded) } else { Err("голос не прозвучал".into()) };
                }
                Ok(pcm) => {
                    let is_loud = loud(&pcm);
                    if !gate.accept(is_loud, Instant::now()) {
                        continue;
                    }
                    if !started {
                        if !is_loud {
                            continue;
                        }
                        self.start_voice(sess)?;
                        self.leds.set(Mode::Speaking);
                        led_guard.active = true;
                        let lead = sess.rate().saturating_mul(opts.lead_silence_ms) / 1000;
                        if lead > 0 {
                            let _ = self.player.write(&vec![0; lead]);
                        }
                        started = true;
                    }
                    if !record_overflow {
                        if recorded.len() + pcm.len() <= max_record {
                            recorded.extend_from_slice(&pcm);
                        } else {
                            recorded.clear();
                            record_overflow = true;
                        }
                    }
                    if self.player.write(&pcm).is_err() && !self.player.playing() {
                        return Err(INTERRUPTED.into());
                    }
                    self.leds.level(peak(&pcm) / 9000.0);
                    if is_loud {
                        heard = true;
                        quiet_since = Instant::now();
                    }
                }
            }
        }
        self.player.finish(Duration::from_secs(3));
        Ok(recorded)
    }

    /// «Джарвис» посреди ответа: замолчать сразу, слушать новую фразу.
    fn interrupt(&self, sess: &Arc<dyn Session>, prob: f32) {
        log::info!("Джарвис: перебили словом (уверенность {prob:.2}) — замолкаю");
        sess.dialog().mute();
        self.player.stop(true);
        let mut st = self.st.lock().unwrap();
        st.echo.stopped(Instant::now());
        st.playback_started_at = None;
        drop(st);
        self.leds.set(Mode::Listening);
    }

    /// Прервать разговор и музыку (кнопка «Стоп» в настройках, Home Assistant).
    pub fn stop(&self, reason: &str) {
        self.end_chat(reason);
        let (music, host) = (self.music.clone(), self.host.clone());
        self.rt.spawn(async move { music.stop_all(&host).await; });
    }

    /// Прервать разговор и поставить активную музыку на паузу (голосовая команда «стоп»).
    pub fn stop_voice(&self, reason: &str) {
        self.end_chat(reason);
        if self.alarm_blocks_voice() && self.is_alarm_streaming() {
            return;
        }
        let (music, host) = (self.music.clone(), self.host.clone());
        self.rt.spawn(async move { music.pause_all(&host).await; });
    }

    /// Закончить разговор и остановить голосовой вывод.
    /// Мгновенно добавить фразы только что сохранённого сценария в локальный список (до перезагрузки HA).
    pub fn add_local_phrases(&self, extra: &[String]) {
        let cleaned: Vec<String> = extra
            .iter()
            .map(|s| crate::phrasespot::clean(s))
            .filter(|s| !s.is_empty())
            .collect();
        if cleaned.is_empty() {
            return;
        }
        let mut slot = self.phrases.list.lock().unwrap();
        let mut next = (**slot).clone();
        next.extend(cleaned);
        next.sort();
        next.dedup();
        if slot.as_slice() != next.as_slice() {
            let n = next.len();
            *slot = Arc::new(next);
            log::info!("быстрые фразы: {n} из сценариев Home Assistant");
        }
    }

    /// Отложенно перечитать сценарии Home Assistant (после перезагрузки конфигурации HA).
    pub fn refresh_phrases_delayed(self: &Arc<Self>, delay: Duration) {
        let w = Arc::downgrade(self);
        self.rt.spawn(async move {
            tokio::time::sleep(delay).await;
            if let Some(e) = w.upgrade() {
                e.refresh_phrases(true);
            }
        });
    }

    pub(crate) fn match_ha_phrase(&self, text: &str) -> Option<String> {
        let t = crate::phrasespot::norm(text);
        if t.is_empty() {
            return None;
        }
        let phrases = self.listener.phrases();
        let mut bare: &str = &t;
        if let Some(rest) = t
            .strip_prefix("джарвис ")
            .or_else(|| t.strip_prefix("алиса "))
            .or_else(|| t.strip_prefix("яндекс "))
        {
            bare = rest;
        } else {
            for p in &phrases {
                let np = crate::phrasespot::norm(p);
                if !np.is_empty()
                    && let Some(rest) = t.strip_prefix(&np)
                    && let Some(rest) = rest.strip_prefix(' ')
                {
                    bare = rest;
                    break;
                }
            }
        }
        let list = self.phrases.list.lock().unwrap();
        list.iter()
            .find(|p| {
                let pn = crate::phrasespot::norm(p);
                !pn.is_empty() && (pn == t || pn == bare)
            })
            .cloned()
    }

    /// Обновить фразы-активаторы из сценариев HA (в фоне, не чаще раза в 2 минуты).
    pub fn refresh_phrases(self: &Arc<Self>, force: bool) {
        {
            let mut at = self.phrases.fetched.lock().unwrap();
            if !force && at.is_some_and(|t| t.elapsed() < Duration::from_secs(120)) {
                return;
            }
            *at = Some(Instant::now());
        }
        let w = Arc::downgrade(self);
        self.rt.spawn(async move {
            let Some(e) = w.upgrade() else { return };
            match e.tools.ha_phrases(force).await {
                Ok(v) => {
                    let mut list: Vec<String> = v
                        .as_array()
                        .into_iter()
                        .flatten()
                        .flat_map(|a| a["phrases"].as_array().cloned().unwrap_or_default())
                        .filter_map(|p| p.as_str().map(crate::phrasespot::clean))
                        .filter(|p| !p.is_empty())
                        .collect();
                    list.sort();
                    list.dedup();
                    let (changed, len) = {
                        let mut slot = e.phrases.list.lock().unwrap();
                        let diff = slot.as_slice() != list.as_slice();
                        let len = list.len();
                        *slot = Arc::new(list);
                        (diff, len)
                    };
                    if changed {
                        log::info!("быстрые фразы: {len} из сценариев Home Assistant");
                    }
                    // заранее найти сервер, чтобы первая активация не ждала поиска в сети
                    if len > 0 && let Some(plugin) = e.phrase_plugin() {
                        let _ = plugin.call("status", serde_json::Value::Null).await;
                    }
                }
                Err(err) => log::debug!("быстрые фразы: список не получен: {err}"),
            }
        });
    }

    /// После слова: 10 секунд параллельно с ИИ слушаем фразы-активаторы через Vosk.
    /// Плагин «Быстрые фразы» с его настройками и подсказкой, где искать сервер (адрес HA).
    pub fn phrase_plugin(&self) -> Option<crate::phrasespot::Plugin> {
        let runtime = self.host.provider("vosk").ok()?;
        let settings = serde_json::Value::Object(self.host.settings("vosk"));
        let ha = self.store.with(|s| s.home_assistant["url"].as_str().unwrap_or("").to_string());
        Some(crate::phrasespot::Plugin { runtime, settings, hints: if ha.is_empty() { vec![] } else { vec![ha] } })
    }

    /// Warm the cloud connection while the first utterance is offered to the local recognizer.
    /// Ждём, только пока хозяин говорит: если после слова тишина, быстрой фразы нет и ждать нечего —
    /// сразу играет быстрый отклик и открывается разговор (раньше тишина стоила 3 с и глушила отклик).
    /// Тишина сразу после слова активации: хозяин не продолжил фразу и не отменил разговор.
    fn quiet_after_wake(&self, wake_at: Instant, gap: Duration) -> bool {
        loop {
            {
                let st = self.st.lock().unwrap();
                if st.aborted || st.input_at.is_some_and(|at| at >= wake_at) {
                    return false;
                }
            }
            if wake_at.elapsed() >= gap {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn wait_for_local_phrase(&self, wake_at: Instant) -> bool {
        let until = wake_at + Duration::from_secs(3);
        let mut waited = false;
        while Instant::now() < until {
            let (aborted, spoke) = {
                let st = self.st.lock().unwrap();
                (st.aborted, st.input_at.is_some_and(|at| at >= wake_at))
            };
            if aborted || !self.phrase_spot.lock().unwrap().as_ref().is_some_and(|spot| spot.pending())
            { break; }
            if !spoke && wake_at.elapsed() >= LOCAL_PHRASE_SILENCE {
                waited = false;
                break;
            }
            waited = spoke;
            std::thread::sleep(Duration::from_millis(20));
        }
        // Once audio reaches the provider, an old Vosk reply may no longer claim this turn.
        *self.phrase_spot.lock().unwrap() = None;
        waited
    }

    fn claim_ha_phrase(&self, epoch: u64, require_busy: bool) -> bool {
        let mut st = self.st.lock().unwrap();
        if self.speech_epoch.load(Ordering::SeqCst) != epoch
            || (require_busy && !st.busy)
            || (st.busy && (st.aborted || st.phrase_claimed))
        { return false; }
        if st.busy {
            st.phrase_claimed = true;
            st.aborted = true;
            st.end_reason = Some("command");
        }
        true
    }

    fn start_phrase_spot(self: &Arc<Self>, preroll: &[i16], epoch: u64) {
        let Some(plugin) = self.phrase_plugin() else {
            *self.phrase_spot.lock().unwrap() = None;
            return;
        };
        let scenario = self.phrases.list.lock().unwrap().clone();
        self.refresh_phrases(scenario.is_empty());
        // свои сценарии + встроенные «включи/выключи свет», которые умный дом выполнит без модели
        let mut merged: Vec<String> = scenario.iter().cloned().collect();
        for b in BUILTIN_PHRASES {
            if !merged.iter().any(|p| crate::phrasespot::norm(p) == *b) {
                merged.push((*b).to_string());
            }
        }
        let phrases = Arc::new(merged);
        let w = Arc::downgrade(self);
        let spot = crate::phrasespot::start(
            &self.rt,
            plugin,
            phrases,
            RATE,
            Box::new(move |phrase| {
                if let Some(e) = w.upgrade() {
                    // Claim the turn before releasing the cloud audio gate.
                    let pending = e.phrase_spot.lock().unwrap();
                    if pending.is_some() && e.claim_ha_phrase(epoch, true) {
                        drop(pending);
                        std::thread::spawn(move || e.execute_ha_phrase(&phrase, epoch));
                    }

                }
            }),
        );
        for chunk in preroll.chunks(RATE / 50) {
            spot.feed(chunk);
        }
        *self.phrase_spot.lock().unwrap() = Some(spot);
    }

    /// Vosk узнал фразу из сценария: закрываем разговор и отдаём фразу Home Assistant.
    fn on_phrase_hit(&self, phrase: &str, epoch: u64, require_busy: bool) {
        if self.claim_ha_phrase(epoch, require_busy) {
            self.execute_ha_phrase(phrase, epoch);
        }
    }

    fn execute_ha_phrase(&self, phrase: &str, epoch: u64) {
        if self.speech_epoch.load(Ordering::SeqCst) != epoch { return; }
        *self.phrase_spot.lock().unwrap() = None;
        let t0 = Instant::now();
        let key = crate::phrasespot::norm(phrase);
        let in_scenario = self.phrases.list.lock().unwrap().iter().any(|p| crate::phrasespot::norm(p) == key);
        if !in_scenario && BUILTIN_PHRASES.contains(&key.as_str()) {
            // встроенная фраза: тот же быстрый путь умного дома, что и без слова, комната — колонки
            match self.rt.block_on(self.tools.fast_smart_home(&key)) {
                Some(r) => {
                    log::info!("Джарвис: «{phrase}» → {}, быстрая фраза ({:.2} с): {}", r.route, t0.elapsed().as_secs_f64(), r.answer);
                    self.journal.note(r.route, phrase, &r.answer);
                    if !r.ok {
                        self.leds.flash_error();
                    }
                    self.iot_earcon(&key, r.ok);
                }
                None => {
                    log::info!("Джарвис: «{phrase}» — умный дом не разобрал команду");
                    self.iot_earcon(&key, false);
                }
            }
            if self.speech_epoch.load(Ordering::Acquire) == epoch && !self.saying.load(Ordering::Relaxed) {
                self.leds.set(Mode::Off);
            }
            return;
        }
        match self.rt.block_on(self.tools.ha_run_phrase(phrase)) {
            Ok((speech, feedback)) => {
                log::info!(
                    "Джарвис: «{phrase}» → Home Assistant, фраза-активатор ({:.2} с){}",
                    t0.elapsed().as_secs_f64(),
                    if speech.is_empty() { String::new() } else { format!(": {speech}") }
                );
                self.journal.note("Home Assistant", phrase, if speech.is_empty() { "Сценарий запущен." } else { &speech });
                if !feedback && !self.saying.load(Ordering::Relaxed) {
                    self.iot_earcon(phrase, true);
                }
            }
            Err(err) => {
                log::info!("Джарвис: «{phrase}» — фраза-активатор не сработала: {err}");
                self.leds.flash_error();
                self.iot_earcon(phrase, false);
            }
        }
        if self.speech_epoch.load(Ordering::Acquire) == epoch && !self.saying.load(Ordering::Relaxed) {
            self.leds.set(Mode::Off);
        }
    }

    pub(crate) fn speech_generation(&self) -> u64 {
        self.speech_epoch.load(Ordering::Acquire)
    }

    pub fn end_chat(&self, reason: &str) {
        self.speech_epoch.fetch_add(1, Ordering::SeqCst);
        self.speech_notify.notify_waiters();
        self.stop_alarm_preview();
        if !self.alarm_requires_button() {
            self.player.interrupt_now();
            let _ = self.dismiss_timer(reason);
            self.leds.set(Mode::Off);
        }
        if self.error_speaking.load(Ordering::Relaxed) {
            std::thread::spawn(alice::cancel_vocalize);
        }
        let sess = {
            let mut st = self.st.lock().unwrap();
            let sess = st.live.take();
            if st.busy || sess.is_some() {
                st.aborted = true;
                st.end_reason = Some(if reason.to_lowercase().contains("алис") { "alice" } else { "stop" });
            }
            if sess.is_none() && st.busy {
                log::info!("Джарвис: остановлен до начала разговора ({reason})");
            }
            sess
        };
        if let Some(sess) = sess {
            log::info!("Джарвис: разговор прерван ({reason})");
            sess.dialog().mute();
            self.rt.spawn_blocking(move || sess.close());
        }
    }

    fn claim_voice_music_transport(&self, op: &'static str) -> bool {
        let mut last = self.last_music_cmd.lock().unwrap();
        if last.is_some_and(|(prev, at)| prev == op && at.elapsed() < VOICE_MUSIC_DEDUPE) {
            return false;
        }
        *last = Some((op, Instant::now()));
        true
    }

    /// Журнал maind: штатный споттер «Алиса» — Джарвис уступает.
    fn watch_alice(self: &Arc<Self>) {
        let w1 = Arc::downgrade(self);
        let w2 = Arc::downgrade(self);
        let last_jarvis_req = std::sync::Mutex::new(None::<Instant>);
        alice::follow_logs(vec![
            (alice::MAIND_LOG, Box::new(move |line| {
                let Some(e) = w1.upgrade() else { return };
                alice::update_native_voice_log(line);
                if is_jarvis_alice_log(line) {
                    *last_jarvis_req.lock().unwrap() = Some(Instant::now());
                }
                if line.contains("onPhraseSpotted") && line.contains("alice_capability") && e.talking() {
                    e.end_chat("позвали Алису");
                    let _ = e.rt.block_on(e.music.call(&e.host, "stop", serde_json::Value::Null));
                }
                if line.contains("Toggle play/pause") {
                    if e.timers.is_ringing() {
                        let _ = e.dismiss_timer_button("кнопка");
                    } else {
                        e.rt.block_on(e.music.pause_button(&e.host));
                    }
                }
                if let Some(op) = parse_alice_player_frame(line) {
                    let from_jarvis = last_jarvis_req
                        .lock()
                        .unwrap()
                        .is_some_and(|t| t.elapsed() < ALICE_SELF_REQ_WINDOW);
                    if !from_jarvis && !(e.alarm_blocks_voice() && e.is_alarm_streaming()) {
                        let st = e.music.state();
                        let alice_playing = e.music.alice.lock().unwrap().playing();
                        if should_handle_alice_player_op(op, st.playing, st.paused, alice_playing) {
                            if !e.claim_voice_music_transport(op) {
                                log::info!("Джарвис: команда плеера Алисы ({op}) уже выполнена — пропускаю дубль");
                            } else {
                                log::info!("Джарвис: команда плеера Алисы → музыка: {op}");
                                let args = if op == "like" {
                                    serde_json::json!({"liked": true})
                                } else {
                                    serde_json::Value::Null
                                };
                                let e_cmd = e.clone();
                                e.rt.clone().spawn(async move {
                                    let _ = e_cmd.music.call(&e_cmd.host, op, args).await;
                                });
                            }
                        }
                    }
                }
                let (started, id) = e.music.alice.lock().unwrap().main_log(line);
                if started || id.is_some() {
                    e.rt.clone().spawn(async move {
                        if started { e.music.alice_started(&e.host).await; }
                        if let Some(id) = id
                            && !e.music.alice.lock().unwrap().has_track(&id)
                            && let Some(track) = crate::alice_music::lookup(&id).await
                        {
                            e.music.alice.lock().unwrap().set_track(&id, track);
                        }
                    });
                }
            })),
            ("/data/quasar/daemons_logs/mediad.log", Box::new(move |line| {
                let Some(e) = w2.upgrade() else { return };
                let started = e.music.alice.lock().unwrap().media_log(line);
                if started { e.rt.block_on(e.music.alice_started(&e.host)); }
            })),
        ]);
    }
}

const VOICE_MUSIC_DEDUPE: Duration = Duration::from_millis(1500);
const ALICE_SELF_REQ_WINDOW: Duration = Duration::from_secs(2);

fn parse_alice_player_frame(line: &str) -> Option<&'static str> {
    let (_, rest) = line.split_once("Parsed frames=[")?;
    let inside = rest.split(']').next()?;
    for frame in inside.split(',') {
        match frame.trim() {
            "personal_assistant.scenarios.player.pause" => return Some("pause"),
            "personal_assistant.scenarios.player.continue" => return Some("resume"),
            "personal_assistant.scenarios.player.next_track" => return Some("next"),
            "personal_assistant.scenarios.player.previous_track" => return Some("prev"),
            "personal_assistant.scenarios.player.like" => return Some("like"),
            "personal_assistant.scenarios.player.dislike" => return Some("dislike"),
            _ => {}
        }
    }
    None
}

fn is_jarvis_alice_log(line: &str) -> bool {
    line.contains("vins=jarvis-") || line.contains("requestId=jarvis-")
}

fn should_handle_alice_player_op(op: &str, plugin_playing: bool, plugin_paused: bool, alice_playing: bool) -> bool {
    match op {
        "pause" => plugin_playing,
        "next" | "prev" | "like" | "dislike" => plugin_playing || (plugin_paused && !alice_playing),
        "resume" => plugin_paused && !alice_playing,
        _ => false,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum HandleResult {
    Pass,
    Done,
    DoneSay(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpotAction {
    Ignore,
    StopAll,
    DismissTimer,
    EndChat,
    StopSpeaking,
    MusicTransport(&'static str),
    SpeakerVolume(i64),
    HomeCommand(&'static str),
    /// Команда Bluetooth сразу после слова: выполняем сами, не дожидаясь модели.
    Bluetooth(bool),
}

/// Во время активной речи модели спустя первые 3 с после активации 28-словный spotcmd
/// может ложно принять «замолчи» за «громче/тише» — игнорируем такие срабатывания.
fn should_ignore_spot_volume(talking: bool, player_playing: bool, fresh_wake: bool) -> bool {
    talking && player_playing && !fresh_wake
}

/// Штатный распознаватель команд рассчитан на звук без нашего усиления микрофона.
/// Пока играет музыка и разговора нет, отдаём ему звук без усиления: на Миди с +15 дБ
/// остаток музыки после эхоподавления раз в несколько минут становился «громче» или «тише».
fn spot_feed_input(raw: &[i16], gain_db: i64, quiet_music: bool) -> Option<Vec<i16>> {
    if !quiet_music || gain_db <= 0 {
        return None;
    }
    let k = 10f32.powf(-(gain_db as f32) / 20.0);
    Some(raw.iter().map(|&v| (f32::from(v) * k).round() as i16).collect())
}

/// Классифицирует фразу локального command spotter (для тестов совместимости без звонящего таймера).
#[cfg_attr(not(test), allow(dead_code))]
fn classify_spot_command(
    phrase: &str,
    talking: bool,
    music_playing: bool,
    music_paused: bool,
) -> SpotAction {
    classify_spot_command_with(phrase, talking, false, music_playing, music_paused, false)
}

fn classify_spot_command_with(
    phrase: &str,
    talking: bool,
    timer_ringing: bool,
    music_playing: bool,
    music_paused: bool,
    allow_home: bool,
) -> SpotAction {
    let w = phrase.to_lowercase().replace('ё', "е");
    let has = |s: &str| w.contains(s);
    if timer_ringing
        && (fastcmd::is_stop_all(phrase)
            || fastcmd::is_stop(phrase)
            || has("стоп")
            || has("хватит")
            || has("пауза")
            || has("тихо")
            || has("выключ")
            || has("отмен")
            || has("убер")
            || has("замолч")
            || has("заткн")
            || has("отбой"))
    {
        return SpotAction::DismissTimer;
    }
    if talking && let Some(on) = crate::bluetooth::parse_bt_command(phrase) {
        return SpotAction::Bluetooth(on);
    }
    if !talking {
        // свет без слова «Джарвис» работает и при музыке: со словом команду разбирает модель или Vosk
        if allow_home {
            if has("включи свет") {
                return SpotAction::HomeCommand("включи свет");
            }
            if has("выключи свет") {
                return SpotAction::HomeCommand("выключи свет");
            }
        }
        // «громче/тише» без слова — и при музыке, и без неё
        if has("громче") {
            return SpotAction::SpeakerVolume(1);
        }
        if has("тише") {
            return SpotAction::SpeakerVolume(-1);
        }
        if music_playing {
            if has("пауза") || has("стоп") || fastcmd::is_stop_all(phrase) {
                return SpotAction::MusicTransport("pause");
            }
            if has("следующ") || has("дальше") || has("пропуст") || has("переключ") {
                return SpotAction::MusicTransport("next");
            }
            if has("предыдущ") || has("назад") || has("прошл") {
                return SpotAction::MusicTransport("prev");
            }
            // «дизлайк» содержит подстроку «лайк», поэтому проверяем его раньше
            if has("дизлайк") {
                return SpotAction::MusicTransport("dislike");
            }
            if has("лайк") {
                return SpotAction::MusicTransport("like");
            }
            return SpotAction::Ignore;
        }
        if music_paused {
            if has("продолж") || has("играй") || has("сними с пауз") || has("сними пауз") {
                return SpotAction::MusicTransport("resume");
            }
            return SpotAction::Ignore;
        }
        if fastcmd::is_stop_all(phrase) {
            return SpotAction::StopAll;
        }
        return SpotAction::Ignore;
    }
    if fastcmd::is_stop_all(phrase) {
        return SpotAction::StopAll;
    }
    if fastcmd::is_stop(phrase)
        || has("хватит")
        || has("стоп")
        || has("отбой")
        || has("замолч")
        || has("заткн")
        || has("тихо")
    {
        SpotAction::EndChat
    } else if has("пауза") {
        SpotAction::StopSpeaking
    } else if has("громче") {
        // как у Алисы: «Джарвис, громче» — громкость колонки
        SpotAction::SpeakerVolume(1)
    } else if has("тише") {
        SpotAction::SpeakerVolume(-1)
    } else {
        SpotAction::Ignore
    }
}

pub fn alarm_software_gain(elapsed_s: f64, fade_in_s: u16, hw_ramp: bool) -> f64 {
    if fade_in_s == 0 {
        return 1.0;
    }
    let e = if elapsed_s.is_finite() { elapsed_s.max(0.0) } else { 0.0 };
    let t = if hw_ramp {
        // Основное плавное нарастание идёт по ALSA Master (0% → цель); здесь только короткий мягкий старт от нуля.
        let intro = (f64::from(fade_in_s) * 0.1).clamp(0.5, 2.0);
        (e / intro).clamp(0.0, 1.0)
    } else {
        (e / f64::from(fade_in_s)).clamp(0.0, 1.0)
    };
    t * t
}

pub fn alarm_ramp_gain(elapsed_s: f64, fade_in_s: u16) -> f64 {
    alarm_software_gain(elapsed_s, fade_in_s, false)
}

fn scale_pcm_into(chunk: &[i16], gain: f64, out: &mut Vec<i16>) {
    out.clear();
    out.extend(
        chunk
            .iter()
            .map(|&s| (f64::from(s) * gain).round().clamp(-32768.0, 32767.0) as i16),
    );
}

#[cfg(test)]
mod tests {
    #[test]
    fn waits_for_the_duration_after_a_transcript_pause() {
        use super::{Duration, command_settled, fastcmd::AliceSchedule::{None as SchedNone, Pending, Ready}};
        let pause = Duration::from_millis;
        assert!(command_settled(SchedNone, true, pause(350), pause(0)));
        assert!(!command_settled(SchedNone, false, pause(400), pause(400)));
        assert!(!command_settled(SchedNone, false, pause(500), pause(100)));
        assert!(command_settled(SchedNone, false, pause(500), pause(500)));
        assert!(command_settled(SchedNone, false, pause(1650), pause(100)));
        assert!(!command_settled(Pending, false, pause(400), pause(400)));
        assert!(!command_settled(Pending, false, pause(1800), pause(1100)));
        assert!(!command_settled(Ready, false, pause(750), pause(100)));
        assert!(command_settled(Ready, false, pause(800), pause(650)));
        assert!(command_settled(Pending, false, pause(2300), pause(800)));
    }

    #[test]
    fn helpers() {
        assert!(super::loud(&[0, 700]) && !super::loud(&[600, -600]));
        assert_eq!(super::boost(&[1000], 6)[0], 1995);
        assert_eq!(super::peak(&[-32768, 5]), 32768.0);
    }

    #[test]
    fn input_activity_detects_quiet_speech_and_ignores_ambient_noise_and_spikes() {
        let mut detector = super::InputActivity::default();
        let background: Vec<i16> = (0..320).map(|i| if i % 2 == 0 { 36 } else { -36 }).collect();
        for _ in 0..100 {
            assert!(!detector.observe(&background, false, 0));
        }
        let mut spike = background.clone();
        spike[80] = i16::MAX;
        assert!(!detector.observe(&spike, true, 0));
        let quiet_speech: Vec<i16> = (0..320).map(|i| {
            ((i as f32 * std::f32::consts::TAU * 180.0 / 16_000.0).sin() * 180.0) as i16
        }).collect();
        assert!(!super::loud(&quiet_speech));
        for _ in 0..500 {
            assert!(detector.observe(&quiet_speech, true, 0));
        }
        assert!(!detector.observe(&background, true, 0));
    }

    #[test]
    fn input_activity_hears_quiet_speech_right_after_loud_wake_word_and_respects_boost() {
        let mut detector = super::InputActivity::default();
        let quiet_room: Vec<i16> = (0..320).map(|i| if i % 2 == 0 { 15 } else { -15 }).collect();
        for _ in 0..120 {
            assert!(!detector.observe(&quiet_room, false, 0));
        }
        // Громкое слово «Джарвис» (~0.8 с) пока listening == false не должно задирать фоновый порог.
        let wake_word: Vec<i16> = (0..320).map(|i| {
            ((i as f32 * std::f32::consts::TAU * 220.0 / 16_000.0).sin() * 2500.0) as i16
        }).collect();
        for _ in 0..40 {
            assert!(detector.observe(&wake_word, false, 0));
        }
        let distant_speech: Vec<i16> = (0..320).map(|i| {
            ((i as f32 * std::f32::consts::TAU * 180.0 / 16_000.0).sin() * 100.0) as i16
        }).collect();
        assert!(detector.observe(&distant_speech, true, 0));
        assert!(!detector.observe(&quiet_room, true, 0));

        // С усилением mic_boost_db = 12 ещё более тихая речь слышна, а ровный фон комнаты по-прежнему тихий.
        let whisper: Vec<i16> = (0..320).map(|i| {
            ((i as f32 * std::f32::consts::TAU * 180.0 / 16_000.0).sin() * 55.0) as i16
        }).collect();
        let very_quiet_room: Vec<i16> = (0..320).map(|i| if i % 2 == 0 { 10 } else { -10 }).collect();
        for _ in 0..80 {
            assert!(!detector.observe(&very_quiet_room, false, 12));
        }
        assert!(detector.observe(&whisper, true, 12));
        assert!(!detector.observe(&very_quiet_room, true, 12));

        // Постоянный фоновый шум (>4 с без пауз в простое) постепенно адаптирует фон.
        let steady_fan: Vec<i16> = (0..320).map(|i| if i % 2 == 0 { 120 } else { -120 }).collect();
        for _ in 0..350 {
            detector.observe(&steady_fan, false, 0);
        }
        assert!(!detector.observe(&steady_fan, true, 0));
    }

    #[test]
    fn echo_guard_covers_queued_audio_and_reopens_after_explicit_interrupt() {
        let now = std::time::Instant::now();
        let ms = std::time::Duration::from_millis;
        let mut echo = super::EchoWindow::default();
        assert!(!echo.muted(now));
        let half_second = vec![1500; 12_000];
        echo.played(now, &half_second, 24_000);
        echo.played(now + ms(10), &half_second, 24_000);
        assert!(echo.muted(now + ms(1790)));
        assert!(!echo.muted(now + ms(1801)));
        echo.stopped(now + ms(300));
        assert!(echo.muted(now + ms(1099)));
        assert!(!echo.muted(now + ms(1101)));
    }

    #[cfg(feature = "lua")]
    #[tokio::test]
    async fn profile_missing_checks_classic_stages_independently() {
        let dir = std::env::temp_dir().join(format!("jarvis-pm-{}", crate::settings::rand_hex(6)));
        for (id, provides, src) in [
            ("stt-p", "stt", "return {transcribe=function() return {text=''} end}"),
            ("llm-p", "llm", "return {chat=function() return 'ok' end}"),
            ("tts-p", "tts", "return {speak=function() return {audio='',rate=24000} end}"),
        ] {
            let p = dir.join("plugins").join(id);
            std::fs::create_dir_all(&p).unwrap();
            std::fs::write(p.join("plugin.json"), serde_json::json!({"id":id,"name":id,"version":"1","kind":"lua","category":"assistant","main":"main.lua","provides":[provides]}).to_string()).unwrap();
            std::fs::write(p.join("main.lua"), src).unwrap();
        }
        let host = super::Host::new(dir.clone(), crate::plugins::Hooks::default());
        host.load().await;
        let s = super::Settings::default();
        let mut p = super::Profile {
            mode: "classic".into(),
            engine: "classic".into(),
            stt_engine: "stt-p".into(),
            llm_engine: "llm-p".into(),
            tts_engine: "tts-p".into(),
            ..Default::default()
        };
        assert_eq!(super::profile_missing(&host, &s, &p), "");
        p.tts_engine = "missing-tts".into();
        assert!(super::profile_missing(&host, &s, &p).contains("missing-tts"));
        p.tts_engine = "tts-p".into();
        p.llm_engine = "missing-llm".into();
        assert!(super::profile_missing(&host, &s, &p).contains("missing-llm"));
        p.llm_engine = "llm-p".into();
        p.stt_engine = "missing-stt".into();
        assert!(super::profile_missing(&host, &s, &p).contains("missing-stt"));
        host.stop_all().await;
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn voice_failure_cooldown_deduplicates_and_skips_expected_stops() {
        let dir = std::env::temp_dir().join(format!("jarvis-vf-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let store = super::Store::open(dir.join("settings.json")).unwrap();
        let host = super::Host::new(dir.clone(), crate::plugins::Hooks::default());
        let proxy = crate::vpn::Proxy::new(store.clone());
        let mic = super::Mic::new(dir.join("mic.sock"), Box::new(|| 0));
        let player = super::Player::new(&dir, Box::new(|| 40), Box::new(|| 1.0));
        let leds = super::Leds::new(Box::new(crate::settings::default_led));
        let journal = std::sync::Arc::new(super::Journal::default());
        let tools = std::sync::Arc::new(super::Tools::new(host.clone(), store.clone()));
        let (listener, _) = super::Listener::new(&dir, &store, false);
        let music = std::sync::Arc::new(crate::music::Music::default());
        let timers = crate::timers::Timers::open(dir.join("timers.json"));
        let bio = std::sync::Arc::new(crate::bio::BioStore::open(&dir));
        let raw_mic = crate::audio::RawMicBuf::new(16000 * 3);
        let engine = super::Engine::new(
            tokio::runtime::Handle::current(),
            store,
            host,
            proxy,
            mic,
            player,
            leds,
            journal,
            tools,
            listener,
            dir.clone(),
            music,
            timers,
            bio,
            raw_mic,
        );
        let t0 = std::time::Instant::now();
        let mut f = crate::voice_error::classify(
            "gemini",
            crate::voice_error::Stage::Connect,
            "gemini ответил 429 [retry=45s, quota=PerMinute]",
            None,
            false,
        );
        assert!(engine.should_announce_failure(&f, t0));
        assert!(!engine.should_announce_failure(&f, t0 + std::time::Duration::from_secs(5)));
        assert!(engine.should_announce_failure(&f, t0 + std::time::Duration::from_secs(21)));
        f.expected = true;
        assert!(!engine.should_announce_failure(&f, t0 + std::time::Duration::from_secs(50)));
        let _ = std::fs::remove_dir_all(dir);
    }

    struct SpySession {
        dialog: crate::session::Dialog,
        fed: std::sync::Mutex<Vec<Vec<i16>>>,
        heard_before_first_feed: std::sync::Mutex<Option<bool>>,
        opened_at: std::time::Instant,
    }

    impl SpySession {
        fn new(opened_at: std::time::Instant) -> std::sync::Arc<Self> {
            let journal = std::sync::Arc::new(super::Journal::default());
            std::sync::Arc::new(Self {
                dialog: crate::session::Dialog::new(journal, "chatgpt", "gpt-live"),
                fed: std::sync::Mutex::default(),
                heard_before_first_feed: std::sync::Mutex::new(None),
                opened_at,
            })
        }

        fn all_samples(&self) -> Vec<i16> {
            self.fed.lock().unwrap().iter().flatten().copied().collect()
        }
    }

    impl crate::session::Session for SpySession {
        fn feed(&self, pcm: &[i16]) {
            let mut flag = self.heard_before_first_feed.lock().unwrap();
            if flag.is_none() {
                *flag = Some(self.dialog.heard_input_since(self.opened_at));
            }
            self.fed.lock().unwrap().push(pcm.to_vec());
        }
        fn take_audio(&self) -> Option<std::sync::mpsc::Receiver<Vec<i16>>> { None }
        fn rate(&self) -> usize { super::RATE }
        fn ready(&self, _timeout: std::time::Duration) -> Result<(), String> { Ok(()) }
        fn say(&self, _text: &str) -> Result<(), String> { Ok(()) }
        fn close(&self) {}
        fn dialog(&self) -> &crate::session::Dialog { &self.dialog }
    }

    #[test]
    fn cached_wake_reply_preserves_hold_without_resending_wake_preroll() {
        let opening_at = std::time::Instant::now();
        let preroll: Vec<i16> = (0..super::RATE * 3).map(|i| (i % 97) as i16 + 1000).collect();
        let quiet_hold: Vec<i16> = (0..1280).map(|i| (i % 50) as i16 + 20).collect();

        let mut st = super::St {
            holding: true,
            hold: quiet_hold.clone(),
            input_at: Some(opening_at - std::time::Duration::from_millis(20)),
            ..Default::default()
        };
        let spy = SpySession::new(opening_at);
        let sess: std::sync::Arc<dyn crate::session::Session> = spy.clone();

        let (play_reply, stats) = super::handoff_initial_audio(
            &mut st,
            "chatgpt",
            &preroll,
            opening_at,
            6,
            true,
            &sess,
        );

        assert!(play_reply);
        assert!(!stats.aborted);
        assert!(!stats.heard_input);
        assert!(stats.has_wake_reply);
        assert_eq!(stats.preroll_samples, preroll.len());
        assert_eq!(stats.preroll_fed_samples, 0);
        assert_eq!(stats.hold_samples, quiet_hold.len());
        assert_eq!(stats.fed_samples, quiet_hold.len());
        assert_eq!(stats.dropped_preroll_samples, preroll.len());
        assert_eq!(stats.dropped_hold_samples, 0);
        assert_eq!(spy.all_samples(), super::boost(&quiet_hold, 6));
        assert!(st.hold.is_empty());
        assert!(!st.holding);
        assert!(st.live.is_some());
        // Ложное wake / тихий буфер без срабатывания детектора не подменяет heard_input_since.
        assert!(!spy.dialog.heard_input_since(opening_at));
    }

    #[test]
    fn no_wake_reply_feeds_engine_preroll_tail_and_full_hold_in_order() {
        let opening_at = std::time::Instant::now();
        let preroll: Vec<i16> = (0..super::RATE * 2).map(|i| (i % 1000) as i16).collect();
        let hold: Vec<i16> = (0..960).map(|i| 5000 + (i as i16)).collect();

        for (engine, expected_preroll) in [
            ("chatgpt", super::RATE / 4),
            ("gemini", super::RATE * 4 / 5),
            ("openai", preroll.len()),
        ] {
            let mut st = super::St {
                holding: true,
                hold: hold.clone(),
                ..Default::default()
            };
            let spy = SpySession::new(opening_at);
            let sess: std::sync::Arc<dyn crate::session::Session> = spy.clone();

            let (play_reply, stats) = super::handoff_initial_audio(
                &mut st,
                engine,
                &preroll,
                opening_at,
                0,
                false,
                &sess,
            );

            assert!(!play_reply);
            assert_eq!(stats.preroll_fed_samples, expected_preroll);
            assert_eq!(stats.hold_samples, hold.len());
            assert_eq!(stats.fed_samples, expected_preroll + hold.len());
            assert_eq!(stats.dropped_hold_samples, 0);
            let mut expected = preroll[preroll.len() - expected_preroll..].to_vec();
            expected.extend_from_slice(&hold);
            assert_eq!(spy.all_samples(), expected);
        }
    }

    #[test]
    fn joined_phrase_during_gap_cancels_wake_reply_and_marks_input_before_feed() {
        let opening_at = std::time::Instant::now();
        let preroll: Vec<i16> = (0..super::RATE).map(|i| (i % 500) as i16).collect();
        let hold: Vec<i16> = (0..1120).map(|i| 3000 + i as i16).collect();

        let mut st = super::St {
            holding: true,
            hold: hold.clone(),
            input_at: Some(opening_at + std::time::Duration::from_millis(15)),
            ..Default::default()
        };
        let spy = SpySession::new(opening_at);
        let sess: std::sync::Arc<dyn crate::session::Session> = spy.clone();

        let (play_reply, stats) = super::handoff_initial_audio(
            &mut st,
            "chatgpt",
            &preroll,
            opening_at,
            0,
            true,
            &sess,
        );

        assert!(!play_reply, "слитная фраза сразу после слова должна отменять кешированный отклик");
        assert!(stats.heard_input);
        assert!(!stats.has_wake_reply);
        assert_eq!(*spy.heard_before_first_feed.lock().unwrap(), Some(true));
        assert_eq!(stats.preroll_fed_samples, super::RATE / 4);
        assert_eq!(stats.dropped_hold_samples, 0);
        let mut expected = preroll[preroll.len() - super::RATE / 4..].to_vec();
        expected.extend_from_slice(&hold);
        assert_eq!(spy.all_samples(), expected);
    }

    #[test]
    fn speech_over_wake_reply_and_slow_connect_keeps_exact_stream_without_gaps_or_duplicates() {
        let opening_at = std::time::Instant::now();
        let frames: Vec<Vec<i16>> = (0..5)
            .map(|f| (0..320).map(|i| (f * 1000 + i) as i16).collect())
            .collect();
        let preroll = vec![77i16; super::RATE];

        let mut st = super::St {
            holding: true,
            ..Default::default()
        };
        // Первые 2 кадра пришли до handoff (во время FOLLOW_ON_GAP) -> копятся в st.hold.
        for frame in &frames[..2] {
            if st.holding && st.live.is_none() {
                st.hold.extend_from_slice(frame);
            }
        }

        let spy = SpySession::new(opening_at);
        let sess: std::sync::Arc<dyn crate::session::Session> = spy.clone();
        let (play_reply, stats) = super::handoff_initial_audio(
            &mut st,
            "chatgpt",
            &preroll,
            opening_at,
            0,
            true,
            &sess,
        );
        assert!(play_reply);
        assert_eq!(stats.hold_samples, 640);
        assert_eq!(stats.fed_samples, 640);
        assert_eq!(stats.dropped_hold_samples, 0);

        // Оставшиеся 3 кадра пришли поверх кешированного отклика и медленного подключения -> сразу в st.live.
        for frame in &frames[2..] {
            assert!(!st.holding);
            st.live.as_ref().unwrap().feed(frame);
        }

        let expected: Vec<i16> = frames.into_iter().flatten().collect();
        assert_eq!(spy.all_samples(), expected);
    }

    #[test]
    fn aborted_handoff_drops_cleanly_without_feeding_or_publishing_live_session() {
        let opening_at = std::time::Instant::now();
        let preroll = vec![10i16; 8000];
        let hold = vec![20i16; 960];

        let mut st = super::St {
            holding: true,
            hold: hold.clone(),
            aborted: true,
            ..Default::default()
        };
        let spy = SpySession::new(opening_at);
        let sess: std::sync::Arc<dyn crate::session::Session> = spy.clone();

        let (play_reply, stats) = super::handoff_initial_audio(
            &mut st,
            "chatgpt",
            &preroll,
            opening_at,
            0,
            true,
            &sess,
        );

        assert!(!play_reply);
        assert!(stats.aborted);
        assert_eq!(stats.fed_samples, 0);
        assert_eq!(stats.dropped_hold_samples, hold.len());
        assert_eq!(stats.dropped_preroll_samples, preroll.len());
        assert!(spy.all_samples().is_empty());
        assert!(st.live.is_none());
        assert!(st.hold.is_empty());
        assert!(!st.holding);

        let mut diag = super::InitialAudioDiag::default();
        diag.record(stats);
        let j = diag.to_json();
        assert_eq!(j["activations"], 1);
        assert_eq!(j["aborted"], 1);
        assert_eq!(j["total_dropped_hold_ms"], 60);
        assert_eq!(j["last"]["aborted"], true);
    }

    #[test]
    fn wake_interrupt_blocks_silent_onset_and_low_confidence_echo() {
        let now = std::time::Instant::now();
        let ms = std::time::Duration::from_millis;
        // Выключено настройкой — никогда не перебиваем.
        assert!(!super::should_wake_interrupt(false, true, false, Some(now - ms(1000)), 0.99, now));
        // Плеер молчит (например, LLM ещё думает) — не глушим будущий ответ.
        assert!(!super::should_wake_interrupt(true, false, false, None, 0.99, now));
        // Недавнее пробуждение (<2.5 с) — игнорируем.
        assert!(!super::should_wake_interrupt(true, true, true, Some(now - ms(1000)), 0.99, now));
        // Первые 550 мс воспроизведения (сходимость VQE AEC на первом слове TTS) — игнорируем.
        assert!(!super::should_wake_interrupt(true, true, false, Some(now - ms(250)), 0.99, now));
        // Пограничная уверенность на фоне речи колонки (эхо) — игнорируем.
        assert!(!super::should_wake_interrupt(true, true, false, Some(now - ms(800)), 0.72, now));
        // Уверенный оклик после окна сходимости — перебиваем.
        assert!(super::should_wake_interrupt(true, true, false, Some(now - ms(800)), 0.92, now));
    }

    #[tokio::test]
    async fn play_said_clears_leds_after_finishing_when_idle() {
        let dir = std::env::temp_dir().join(format!("jarvis-say-led-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let store = super::Store::open(dir.join("settings.json")).unwrap();
        let host = super::Host::new(dir.clone(), crate::plugins::Hooks::default());
        let proxy = crate::vpn::Proxy::new(store.clone());
        let mic = super::Mic::new(dir.join("mic.sock"), Box::new(|| 0));
        let player = super::Player::new(&dir, Box::new(|| 40), Box::new(|| 1.0));
        let leds = super::Leds::new(Box::new(crate::settings::default_led));
        let journal = std::sync::Arc::new(super::Journal::default());
        let tools = std::sync::Arc::new(super::Tools::new(host.clone(), store.clone()));
        let (listener, _) = super::Listener::new(&dir, &store, false);
        let music = std::sync::Arc::new(crate::music::Music::default());
        let timers = crate::timers::Timers::open(dir.join("timers.json"));
        let bio = std::sync::Arc::new(crate::bio::BioStore::open(&dir));
        let raw_mic = crate::audio::RawMicBuf::new(16000 * 3);
        let engine = super::Engine::new(
            tokio::runtime::Handle::current(),
            store,
            host,
            proxy,
            mic,
            player,
            leds.clone(),
            journal,
            tools,
            listener,
            dir.clone(),
            music,
            timers,
            bio,
            raw_mic,
        );

        // После озвучки из панели (st.busy == false) подсветка должна вернуться в Mode::Off.
        leds.set(super::Mode::Speaking);
        assert_eq!(leds.phase(), super::Mode::Speaking);
        engine.clear_say_leds(true);
        assert_eq!(leds.phase(), super::Mode::Off);

        // Если озвучку перебила новая активация разговора (st.busy == true), чужой Mode::Listening не сбрасываем.
        engine.st.lock().unwrap().busy = true;
        leds.set(super::Mode::Listening);
        engine.clear_say_leds(true);
        assert_eq!(leds.phase(), super::Mode::Listening);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn session_stuck_silent_closes_unanswered_and_silent_runs_unless_busy() {
        let s = std::time::Duration::from_secs;
        // Ложное пробуждение с фоновым шумом, модель не ответила за 15 с — закрываем.
        assert!(!super::session_stuck_silent(true, false, false, 0, 0, s(14), None));
        assert!(super::session_stuck_silent(true, false, false, 0, 0, s(15), None));
        // Долгая сессия без ответа модели (>45 с) при работающих делегациях не рвётся, а без них закрывается.
        assert!(!super::session_stuck_silent(true, true, false, 1, 2, s(60), Some(s(50))));
        assert!(!super::session_stuck_silent(true, true, true, 0, 2, s(60), Some(s(50))));
        assert!(!super::session_stuck_silent(true, true, false, 0, 2, s(60), Some(s(44))));
        assert!(super::session_stuck_silent(true, true, false, 0, 2, s(60), Some(s(45))));
    }

    #[test]
    fn spot_command_handles_music_transport_and_timer_dismiss() {
        use super::{SpotAction, classify_spot_command, classify_spot_command_with};
        assert_eq!(classify_spot_command("следующий", false, true, false), SpotAction::MusicTransport("next"));
        assert_eq!(classify_spot_command("дальше", false, true, false), SpotAction::MusicTransport("next"));
        assert_eq!(classify_spot_command("предыдущий", false, true, false), SpotAction::MusicTransport("prev"));
        assert_eq!(classify_spot_command("назад", false, true, false), SpotAction::MusicTransport("prev"));
        assert_eq!(classify_spot_command("пауза", false, true, false), SpotAction::MusicTransport("pause"));
        assert_eq!(classify_spot_command("стоп", false, true, false), SpotAction::MusicTransport("pause"));
        assert_eq!(classify_spot_command("стоп", false, false, true), SpotAction::Ignore);
        assert_eq!(classify_spot_command("стоп", true, true, false), SpotAction::StopAll);
        assert_eq!(classify_spot_command("громче", false, true, false), SpotAction::SpeakerVolume(1));
        assert_eq!(classify_spot_command("тише", false, true, false), SpotAction::SpeakerVolume(-1));
        assert_eq!(classify_spot_command("лайк", false, true, false), SpotAction::MusicTransport("like"));
        assert_eq!(classify_spot_command("дизлайк", false, true, false), SpotAction::MusicTransport("dislike"));

        assert_eq!(classify_spot_command("продолжи", false, false, true), SpotAction::MusicTransport("resume"));
        assert_eq!(classify_spot_command("играй", false, false, true), SpotAction::MusicTransport("resume"));
        assert_eq!(classify_spot_command("дальше", false, false, true), SpotAction::Ignore);
        assert_eq!(classify_spot_command("следующий", false, false, true), SpotAction::Ignore);
        assert_eq!(classify_spot_command("назад", false, false, true), SpotAction::Ignore);
        assert_eq!(classify_spot_command("предыдущий", false, false, true), SpotAction::Ignore);
        assert_eq!(classify_spot_command("лайк", false, false, true), SpotAction::Ignore);
        assert_eq!(classify_spot_command("дизлайк", false, false, true), SpotAction::Ignore);
        assert_eq!(classify_spot_command("продолжи", false, false, false), SpotAction::Ignore);
        assert_eq!(classify_spot_command("играй", false, false, false), SpotAction::Ignore);
        assert_eq!(classify_spot_command("лайк", false, false, false), SpotAction::Ignore);
        assert_eq!(classify_spot_command("дизлайк", false, false, false), SpotAction::Ignore);
        assert_eq!(classify_spot_command("лайк", true, true, false), SpotAction::Ignore);
        assert_eq!(classify_spot_command("дизлайк", true, true, false), SpotAction::Ignore);

        // Команды умного дома не перехватываются ни при паузе, ни во время музыки
        assert_eq!(classify_spot_command("включи свет", false, true, false), SpotAction::Ignore);
        assert_eq!(classify_spot_command("включи свет", false, false, true), SpotAction::Ignore);
        assert_eq!(classify_spot_command("выключи свет", false, true, true), SpotAction::Ignore);

        // Звонящий таймер/будильник имеет высший приоритет даже когда музыка/разговор
        assert_eq!(classify_spot_command_with("стоп", false, true, false, false, false), SpotAction::DismissTimer);
        assert_eq!(classify_spot_command_with("стоп", false, false, false, false, true), SpotAction::StopAll);
        assert_eq!(classify_spot_command_with("хватит", false, true, false, false, false), SpotAction::DismissTimer);
        assert_eq!(classify_spot_command_with("пауза", false, true, true, false, false), SpotAction::DismissTimer);
        assert_eq!(classify_spot_command_with("выключи", true, true, false, false, false), SpotAction::DismissTimer);

        // Во время разговора
        assert_eq!(classify_spot_command("хватит", true, false, false), SpotAction::EndChat);
        assert_eq!(classify_spot_command("пауза", true, true, false), SpotAction::StopSpeaking);
        assert_eq!(classify_spot_command("громче", true, true, false), SpotAction::SpeakerVolume(1));
        // без слова и без музыки «тише» тоже работает
        assert_eq!(classify_spot_command("тише", false, false, false), SpotAction::SpeakerVolume(-1));

        // Офлайн-режим умного дома
        assert_eq!(classify_spot_command_with("включи свет", false, false, false, false, true), SpotAction::HomeCommand("включи свет"));
        assert_eq!(classify_spot_command_with("выключи свет", false, false, true, false, true), SpotAction::HomeCommand("выключи свет"));
        // во время разговора («Джарвис, выключи свет») встроенный распознаватель не вмешивается
        assert_eq!(classify_spot_command_with("выключи свет", true, false, false, false, true), SpotAction::Ignore);
        assert_eq!(classify_spot_command("включи блютуз", true, false, false), SpotAction::Bluetooth(true));
        assert_eq!(classify_spot_command("выключи блютуз", true, true, false), SpotAction::Bluetooth(false));
        assert_eq!(classify_spot_command("включи блютуз", false, false, false), SpotAction::Ignore);
    }

    #[test]
    fn single_reply_waits_for_quiet_audio_or_explicit_completion() {
        use super::single_reply_drained;
        let ms = std::time::Duration::from_millis;
        assert!(!single_reply_drained(false, None));
        assert!(single_reply_drained(true, None));
        assert!(!single_reply_drained(true, Some(ms(299))));
        assert!(single_reply_drained(true, Some(ms(300))));
        assert!(!single_reply_drained(false, Some(ms(749))));
        assert!(single_reply_drained(false, Some(ms(750))));
    }

    #[test]
    fn barge_gate_ignores_own_echo_and_lets_owner_through() {
        use super::{BargeFrame, BargeGate};
        let tone = |amp: f64| -> Vec<i16> { (0..320).map(|i| ((i as f64 * 0.3).sin() * amp) as i16).collect() };
        use std::time::{Duration, Instant};
        let mut gate = BargeGate::default();
        let mut t = Instant::now();
        // Ответ Джарвиса: эхо гуляет 600–1500 RMS-ish — шлюз закрыт.
        for i in 0..100 {
            let amp = if i % 10 < 5 { 900.0 } else { 2000.0 };
            assert!(matches!(gate.filter(&tone(amp), t), BargeFrame::Silence(320)), "эхо прошло на кадре {i}");
            t += Duration::from_millis(20);
        }
        // Подтверждённое начало речи отдаётся целиком, включая первый кадр.
        let mut expected = Vec::new();
        for amp in [6500.0, 7000.0, 8000.0] {
            let frame = tone(amp);
            expected.extend_from_slice(&frame);
            assert!(matches!(gate.filter(&frame, t), BargeFrame::Pending));
            t += Duration::from_millis(20);
        }
        let last = tone(9000.0);
        expected.extend_from_slice(&last);
        assert!(matches!(gate.filter(&last, t), BargeFrame::Onset(samples) if samples == expected));
        t += Duration::from_millis(20);
        assert!(matches!(gate.filter(&tone(300.0), t), BargeFrame::Live));
        t += Duration::from_millis(400);
        assert!(matches!(gate.filter(&tone(300.0), t), BargeFrame::Live));
        t += Duration::from_millis(500);
        assert!(matches!(gate.filter(&tone(300.0), t), BargeFrame::Silence(320)));
        assert_eq!(gate.reset(), 0);
        assert!(matches!(gate.filter(&tone(9000.0), t), BargeFrame::Silence(320)));
    }

    #[test]
    fn barge_gate_drops_echo_spikes_and_clears_an_unconfirmed_onset() {
        use super::{BargeFrame, BargeGate};
        use std::time::{Duration, Instant};
        let mut gate = BargeGate::default();
        let mut t = Instant::now();
        for _ in 0..18 {
            assert!(matches!(gate.filter(&[424; 320], t), BargeFrame::Silence(320)));
            t += Duration::from_millis(20);
        }
        // Замер с колонки: 1692 RMS на фоне 424 раньше открывали шлюз на 850 мс.
        assert!(matches!(gate.filter(&[1692; 320], t), BargeFrame::Pending));
        t += Duration::from_millis(20);
        assert!(matches!(gate.filter(&[424; 320], t), BargeFrame::Silence(640)));
        t += Duration::from_millis(20);
        assert!(matches!(gate.filter(&[1692; 320], t), BargeFrame::Silence(320)));
        t += Duration::from_millis(20);
        assert!(matches!(gate.filter(&[3000; 320], t), BargeFrame::Pending));
        assert_eq!(gate.reset(), 320);
        assert_eq!(gate.reset(), 0);
        assert!(matches!(gate.filter(&[424; 320], t), BargeFrame::Silence(320)));
    }

    #[tokio::test]
    async fn dismiss_timer_and_cancel_clear_ringing_immediately() {
        let dir = std::env::temp_dir().join(format!("jarvis-dismiss-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let store = super::Store::open(dir.join("settings.json")).unwrap();
        let host = super::Host::new(dir.clone(), crate::plugins::Hooks::default());
        let proxy = crate::vpn::Proxy::new(store.clone());
        let mic = super::Mic::new(dir.join("mic.sock"), Box::new(|| 0));
        let player = super::Player::new(std::path::Path::new(""), Box::new(|| 40), Box::new(|| 1.0));
        let leds = super::Leds::new(Box::new(crate::settings::default_led));
        let journal = std::sync::Arc::new(super::Journal::default());
        let tools = std::sync::Arc::new(super::Tools::new(host.clone(), store.clone()));
        let (listener, _) = super::Listener::new(&dir, &store, false);
        let music = std::sync::Arc::new(crate::music::Music::default());
        let timers = crate::timers::Timers::open(dir.join("timers.json"));
        let bio = std::sync::Arc::new(crate::bio::BioStore::open(&dir));
        let raw_mic = crate::audio::RawMicBuf::new(16000 * 3);
        let engine = super::Engine::new(
            tokio::runtime::Handle::current(),
            store.clone(),
            host,
            proxy,
            mic,
            player,
            leds,
            journal,
            tools,
            listener,
            dir.clone(),
            music,
            timers.clone(),
            bio,
            raw_mic,
        );

        let now = store.with(|s| s.now());
        timers.add(crate::timers::Kind::Timer, now.timestamp().as_second() - 1, 5, "".into(), vec![]);
        assert!(timers.check_due(now.timestamp().as_second(), &now).is_some());
        assert!(timers.is_ringing());
        assert!(engine.dismiss_timer("стоп"));
        assert!(!timers.is_ringing());
        assert!(!engine.dismiss_timer("стоп"));

        // Голосовая отмена («выключи таймер») пока он уже звенит тоже сбрасывает ringing
        timers.add(crate::timers::Kind::Timer, now.timestamp().as_second() - 1, 5, "".into(), vec![]);
        assert!(timers.check_due(now.timestamp().as_second(), &now).is_some());
        let reply = timers.handle_voice("выключи таймер", &now).unwrap();
        assert_eq!(reply, "Сигнал выключен.");
        assert!(!timers.is_ringing());

        // Будильник «Только кнопка»: голосом/словом/стопом не сбрасывается, кнопкой сбрасывается
        timers.add_alarm(
            now.timestamp().as_second() - 1,
            "Подъём".into(),
            vec![],
            crate::timers::DismissMode::Button,
            30,
            true,
        );
        assert!(timers.check_due(now.timestamp().as_second(), &now).is_some());
        assert!(engine.alarm_blocks_voice());
        assert!(!engine.alarm_blocks_button());
        assert!(!engine.dismiss_timer("стоп"));
        engine.on_command("стоп");
        engine.begin_wake("слово", 0.99, None, None);
        engine.end_chat("стоп");
        assert!(timers.is_ringing());
        assert!(engine.dismiss_timer_button("кнопка"));
        assert!(!timers.is_ringing());

        // Будильник «Только голос»: кнопкой не сбрасывается, голосом сбрасывается
        timers.add_alarm(
            now.timestamp().as_second() - 1,
            "Голосовой".into(),
            vec![],
            crate::timers::DismissMode::Voice,
            15,
            true,
        );
        assert!(timers.check_due(now.timestamp().as_second(), &now).is_some());
        assert!(!engine.alarm_blocks_voice());
        assert!(engine.alarm_blocks_button());
        assert!(!engine.dismiss_timer_button("кнопка"));
        assert!(timers.is_ringing());
        assert!(engine.dismiss_timer("стоп"));
        assert!(!timers.is_ringing());

        // Обычный таймер всё равно выключается и голосом, и кнопкой
        timers.add(crate::timers::Kind::Timer, now.timestamp().as_second() - 1, 5, "".into(), vec![]);
        assert!(timers.check_due(now.timestamp().as_second(), &now).is_some());
        assert!(!engine.alarm_blocks_voice());
        assert!(!engine.alarm_blocks_button());
        assert!(engine.dismiss_timer("стоп"));
        assert!(!timers.is_ringing());

        assert!((super::alarm_ramp_gain(0.0, 0) - 1.0).abs() < 1e-6);
        assert!(super::alarm_ramp_gain(0.0, 30).abs() < 1e-6);
        assert!((super::alarm_ramp_gain(15.0, 30) - 0.25).abs() < 1e-6);
        assert!((super::alarm_ramp_gain(30.0, 30) - 1.0).abs() < 1e-6);
        assert!((super::alarm_ramp_gain(60.0, 30) - 1.0).abs() < 1e-6);

        assert!((super::alarm_software_gain(0.0, 0, true) - 1.0).abs() < 1e-6);
        assert!(super::alarm_software_gain(0.0, 30, true).abs() < 1e-6);
        assert!((super::alarm_software_gain(2.0, 30, true) - 1.0).abs() < 1e-6);

        let ramp = super::AlarmRampHandle::for_test(30, false);
        assert!((engine.alarm_music_gain_scale() - 1.0).abs() < 1e-6);
        assert!((engine.alarm_music_volume(20) - 20).abs() == 0);
        assert!(!engine.play_alarm_stream("https://example.com/bad", &ramp));
        assert!(!engine.play_alarm_stream("https://www.youtube.com/watch?v=dQw4w9WgXcQ", &ramp));
        assert!(!engine.is_alarm_streaming());
        {
            let mut st = engine.alarm_stream.lock().unwrap();
            *st = Some(super::AlarmStreamState {
                provider_id: "youtube".into(),
                ramp: ramp.clone(),
            });
        }
        assert!(engine.is_alarm_streaming());
        assert_eq!(engine.alarm_music_volume(20), 70);
        assert_eq!(engine.alarm_music_volume(90), 90);
        let scaled = engine.alarm_music_gain_scale();
        assert!((0.0..0.2).contains(&scaled), "unexpected ramp scale {scaled}");
        engine.stop_alarm_stream();
        assert!(!engine.is_alarm_streaming());
        assert_eq!(engine.alarm_music_volume(20), 20);

        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn play_said_skips_initial_silence_and_retries_once_if_silent() {
        use std::sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering}, mpsc};
        struct MockTtsSession {
            dialog: crate::session::Dialog,
            rx: Mutex<Option<mpsc::Receiver<Vec<i16>>>>,
            tx: mpsc::Sender<Vec<i16>>,
            say_calls: Arc<AtomicUsize>,
            send_loud_on_retry: bool,
        }
        impl crate::session::Session for MockTtsSession {
            fn feed(&self, _pcm: &[i16]) {}
            fn take_audio(&self) -> Option<mpsc::Receiver<Vec<i16>>> {
                self.rx.lock().unwrap().take()
            }
            fn rate(&self) -> usize { super::RATE }
            fn ready(&self, _timeout: std::time::Duration) -> Result<(), String> { Ok(()) }
            fn say(&self, _text: &str) -> Result<(), String> {
                let n = self.say_calls.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 1 {
                    let _ = self.tx.send(vec![0i16; 320]);
                    let _ = self.tx.send(vec![10i16; 320]);
                } else if self.send_loud_on_retry {
                    let _ = self.tx.send(vec![5000i16; 320]);
                }
                Ok(())
            }
            fn close(&self) {}
            fn dialog(&self) -> &crate::session::Dialog { &self.dialog }
        }

        let dir = std::env::temp_dir().join(format!("jarvis-playsaid-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let store = super::Store::open(dir.join("settings.json")).unwrap();
        let host = super::Host::new(dir.clone(), crate::plugins::Hooks::default());
        let proxy = crate::vpn::Proxy::new(store.clone());
        let mic = super::Mic::new(dir.join("mic.sock"), Box::new(|| 0));
        let player = super::Player::new(std::path::Path::new(""), Box::new(|| 40), Box::new(|| 1.0));
        let leds = super::Leds::new(Box::new(crate::settings::default_led));
        let journal = std::sync::Arc::new(super::Journal::default());
        let tools = std::sync::Arc::new(super::Tools::new(host.clone(), store.clone()));
        let (listener, _) = super::Listener::new(&dir, &store, false);
        let music = std::sync::Arc::new(crate::music::Music::default());
        let timers = crate::timers::Timers::open(dir.join("timers.json"));
        let bio = std::sync::Arc::new(crate::bio::BioStore::open(&dir));
        let raw_mic = crate::audio::RawMicBuf::new(16000 * 3);
        let engine = super::Engine::new(
            tokio::runtime::Handle::current(),
            store,
            host,
            proxy,
            mic,
            player.clone(),
            leds.clone(),
            journal,
            tools,
            listener,
            dir.clone(),
            music,
            timers,
            bio,
            raw_mic,
        );

        let (tx, rx) = mpsc::channel();
        let say_calls = Arc::new(AtomicUsize::new(0));
        let sess = MockTtsSession {
            dialog: crate::session::Dialog::new(Arc::new(super::Journal::default()), "chatgpt", "gpt-live"),
            rx: Mutex::new(Some(rx)),
            tx,
            say_calls: say_calls.clone(),
            send_loud_on_retry: false,
        };
        let epoch = engine.speech_epoch.load(Ordering::SeqCst);
        let err = engine
            .play_said_with(
                &sess,
                "Хорошо, 30 минут, отсчёт пошёл.",
                std::time::Duration::from_millis(250),
                std::time::Instant::now(),
                epoch,
                std::time::Duration::from_millis(80),
            )
            .unwrap_err();
        assert_eq!(err, "голос не успел прозвучать");
        assert_eq!(say_calls.load(Ordering::SeqCst), 2, "say() должен повториться ровно один раз после паузы");
        assert_eq!(leds.phase(), super::Mode::Off, "тихие кадры не должны включать Mode::Speaking");

        let (tx2, rx2) = mpsc::channel();
        let say_calls2 = Arc::new(AtomicUsize::new(0));
        let sess2 = MockTtsSession {
            dialog: crate::session::Dialog::new(Arc::new(super::Journal::default()), "chatgpt", "gpt-live"),
            rx: Mutex::new(Some(rx2)),
            tx: tx2,
            say_calls: say_calls2.clone(),
            send_loud_on_retry: true,
        };
        let res2 = engine.play_said_with(
            &sess2,
            "Хорошо, 30 минут, отсчёт пошёл.",
            std::time::Duration::from_millis(400),
            std::time::Instant::now(),
            epoch,
            std::time::Duration::from_millis(60),
        );
        assert_eq!(say_calls2.load(Ordering::SeqCst), 2);
        if let Err(e) = &res2 {
            assert!(
                e != "голос не успел прозвучать" && e != "голос не прозвучал",
                "{res2:?}"
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    fn new_test_engine(dir: &std::path::Path) -> std::sync::Arc<super::Engine> {
        let store = super::Store::open(dir.join("settings.json")).unwrap();
        let host = super::Host::new(dir.to_path_buf(), crate::plugins::Hooks::default());
        let proxy = crate::vpn::Proxy::new(store.clone());
        let mic = super::Mic::new(dir.join("mic.sock"), Box::new(|| 0));
        let player = super::Player::new(std::path::Path::new(""), Box::new(|| 40), Box::new(|| 1.0));
        let leds = super::Leds::new(Box::new(crate::settings::default_led));
        let journal = std::sync::Arc::new(super::Journal::default());
        let tools = std::sync::Arc::new(super::Tools::new(host.clone(), store.clone()));
        let (listener, _) = super::Listener::new(dir, &store, false);
        let music = std::sync::Arc::new(crate::music::Music::default());
        let timers = crate::timers::Timers::open(dir.join("timers.json"));
        let bio = std::sync::Arc::new(crate::bio::BioStore::open(dir));
        let raw_mic = crate::audio::RawMicBuf::new(16000 * 3);
        super::Engine::new(
            tokio::runtime::Handle::current(),
            store,
            host,
            proxy,
            mic,
            player,
            leds,
            journal,
            tools,
            listener,
            dir.to_path_buf(),
            music,
            timers,
            bio,
            raw_mic,
        )
    }

    #[test]
    fn command_settled_ex_accelerates_finalized_transcripts() {
        use super::{Duration, command_settled_ex, fastcmd::AliceSchedule::{None as SchedNone, Pending, Ready}};
        let ms = Duration::from_millis;
        assert!(command_settled_ex(Ready, false, true, ms(0), ms(350)));
        assert!(command_settled_ex(SchedNone, false, true, ms(0), ms(350)));
        assert!(command_settled_ex(SchedNone, true, true, ms(0), ms(0)));
        assert!(!command_settled_ex(Ready, false, true, ms(100), ms(200)));
        assert!(!command_settled_ex(Pending, false, true, ms(100), ms(500)));
        assert!(!command_settled_ex(Ready, false, false, ms(400), ms(400)));
    }

    #[test]
    fn stale_audio_gate_passes_immediately_when_idle_and_filters_overlap_when_active() {
        let t0 = std::time::Instant::now();
        let ms = std::time::Duration::from_millis;
        let mut idle = super::StaleAudioGate::new(false, false, t0);
        assert!(idle.accept(true, t0));

        let mut busy = super::StaleAudioGate::new(true, false, t0);
        assert!(!busy.accept(true, t0 + ms(80)));
        assert!(!busy.accept(false, t0 + ms(230))); // only 150ms since stale loud at 80ms
        assert!(busy.accept(true, t0 + ms(270))); // >=220ms from start and >=180ms since 80ms
    }

    #[tokio::test]
    async fn say_cache_roundtrip_respects_profile_length_and_gemini_fallback() {
        let dir = std::env::temp_dir().join(format!("jarvis-saycache-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let engine = new_test_engine(&dir);

        let mut p1 = crate::settings::Profile {
            engine: "gemini".into(),
            voice: "Kore".into(),
            live_model: "gemini-3.8-live".into(),
            ..Default::default()
        };
        let phrase = "Хорошо, 5 секунд, отсчёт пошёл.";
        let mut pcm = vec![4000i16; 24_000];
        pcm.extend(vec![10i16; 24_000]); // trailing silence to be trimmed
        engine.store_say_cache(&p1, phrase, 24_000, 1.5, &pcm);

        let hit = engine.cached_say_reply(&p1, phrase).unwrap();
        assert_eq!(hit.rate, 24_000);
        assert_eq!(hit.boost, 1.5);
        assert_eq!(hit.pcm.len(), 24_000 + 24_000 / 8);

        // Surviving Gemini fallback model switch
        p1.live_model = "gemini-2.5-flash".into();
        assert!(engine.cached_say_reply(&p1, phrase).is_some());

        // Different voice misses
        p1.voice = "Fenrir".into();
        assert!(engine.cached_say_reply(&p1, phrase).is_none());

        // Over max char limit is never cached
        p1.voice = "Kore".into();
        let long_phrase = "а".repeat(super::SAY_CACHE_MAX_CHARS + 1);
        engine.store_say_cache(&p1, &long_phrase, 24_000, 1.0, &vec![4000i16; 12_000]);
        assert!(engine.cached_say_reply(&p1, &long_phrase).is_none());

        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn ha_phrase_cache_roundtrip_and_delete() {
        let dir = std::env::temp_dir().join(format!("jarvis-haphrase-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let engine = new_test_engine(&dir);

        let p1 = crate::settings::Profile {
            id: "eleven".into(),
            name: "ElevenLabs".into(),
            mode: "classic".into(),
            tts_engine: "elevenlabs".into(),
            tts_voice: "EXAVITQu4vr4xnSDxMaL".into(),
            ..Default::default()
        };
        let p2 = crate::settings::Profile {
            id: "gem".into(),
            name: "Gemini".into(),
            mode: "live".into(),
            engine: "gemini".into(),
            voice: "Kore".into(),
            ..Default::default()
        };
        let phrase = "Кто тут?";
        assert!(engine.ha_phrase_cache_info(&p1, phrase).is_none());

        let pcm = vec![3000i16; 24_000];
        engine.store_ha_phrase_cache(&p1, phrase, 24_000, 1.2, &pcm);
        let (dur_ms, bytes) = engine.ha_phrase_cache_info(&p1, phrase).unwrap();
        assert_eq!(dur_ms, 1000);
        assert!(bytes > 48_000);
        assert!(engine.ha_phrase_cache_info(&p2, phrase).is_none());
        assert!(engine.delete_ha_phrase_cache(&p1, phrase));
        assert!(engine.ha_phrase_cache_info(&p1, phrase).is_none());

        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn play_said_on_open_reuses_session_and_drains_old_frames() {
        use std::sync::{Arc, Mutex, mpsc};
        struct MockOpenSession {
            dialog: crate::session::Dialog,
            prompts: Mutex<Vec<String>>,
            tx: mpsc::Sender<Vec<i16>>,
        }
        impl crate::session::Session for MockOpenSession {
            fn feed(&self, _pcm: &[i16]) {}
            fn take_audio(&self) -> Option<mpsc::Receiver<Vec<i16>>> {
                panic!("play_said_on_open must reuse existing out receiver without calling take_audio");
            }
            fn rate(&self) -> usize { 24_000 }
            fn out_boost(&self) -> f64 { 4.5 }
            fn ready(&self, _timeout: std::time::Duration) -> Result<(), String> { Ok(()) }
            fn say(&self, text: &str) -> Result<(), String> {
                self.prompts.lock().unwrap().push(text.to_string());
                let tx = self.tx.clone();
                std::thread::spawn(move || {
                    std::thread::sleep(std::time::Duration::from_millis(260));
                    let _ = tx.send(vec![5000i16; 2400]);
                });
                Ok(())
            }
            fn close(&self) {}
            fn dialog(&self) -> &crate::session::Dialog { &self.dialog }
        }

        let dir = std::env::temp_dir().join(format!("jarvis-open-say-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let engine = new_test_engine(&dir);
        let profile = crate::settings::Profile {
            engine: "chatgpt".into(),
            voice: "cove".into(),
            ..Default::default()
        };
        let (tx, rx) = mpsc::channel();
        // Pre-buffered stale loud audio sitting in receiver before handle() finishes
        tx.send(vec![6000i16; 480]).unwrap();
        let sess = MockOpenSession {
            dialog: crate::session::Dialog::new(Arc::new(super::Journal::default()), "chatgpt", "gpt-live"),
            prompts: Mutex::default(),
            tx,
        };
        let epoch = engine.speech_epoch.load(super::Ordering::SeqCst);
        let res = engine.play_said_on_open(
            &sess,
            &rx,
            &profile,
            "Хорошо, 5 секунд, отсчёт пошёл.",
            Some(std::time::Instant::now()),
            epoch,
        );
        let prompts = sess.prompts.lock().unwrap();
        assert_eq!(prompts.len(), 1);
        assert!(prompts[0].contains("Хорошо, 5 секунд, отсчёт пошёл."));
        if let Err(e) = &res {
            assert!(
                e != "голос не успел прозвучать" && e != "голос не прозвучал",
                "{res:?}"
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn timer_handle_keeps_led_on_when_setting_and_clears_when_dismissing() {
        use std::sync::{Arc, mpsc};
        struct DummySession {
            dialog: crate::session::Dialog,
        }
        impl crate::session::Session for DummySession {
            fn feed(&self, _pcm: &[i16]) {}
            fn take_audio(&self) -> Option<mpsc::Receiver<Vec<i16>>> { None }
            fn rate(&self) -> usize { 24_000 }
            fn ready(&self, _timeout: std::time::Duration) -> Result<(), String> { Ok(()) }
            fn say(&self, _text: &str) -> Result<(), String> { Ok(()) }
            fn close(&self) {}
            fn dialog(&self) -> &crate::session::Dialog { &self.dialog }
        }

        let dir = std::env::temp_dir().join(format!("jarvis-timer-led-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let engine = new_test_engine(&dir);
        engine.store.update(|s| {
            s.native_timers = true;
            Ok::<(), std::io::Error>(())
        }).unwrap();
        let sess: Arc<dyn crate::session::Session> = Arc::new(DummySession {
            dialog: crate::session::Dialog::new(Arc::new(super::Journal::default()), "chatgpt", "gpt-live"),
        });

        let eng = engine.clone();
        let s = sess.clone();
        tokio::task::spawn_blocking(move || {
            eng.leds.set(super::Mode::Listening);
            let res = eng.handle(&s, "поставь таймер на 5 секунд", "модель");
            assert_eq!(res, super::HandleResult::DoneSay("Хорошо, 5 секунд, отсчёт пошёл.".into()));
            assert_eq!(eng.leds.phase(), super::Mode::Listening);

            let now = eng.store.with(|st| st.now());
            eng.timers.add(crate::timers::Kind::Timer, now.timestamp().as_second() - 1, 5, "".into(), vec![]);
            assert!(eng.timers.check_due(now.timestamp().as_second(), &now).is_some());
            assert!(eng.timers.is_ringing());
            eng.leds.set(super::Mode::Listening);
            let dismiss = eng.handle(&s, "выключи таймер", "модель");
            assert_eq!(dismiss, super::HandleResult::Done);
            assert!(!eng.timers.is_ringing());
            assert_eq!(eng.leds.phase(), super::Mode::Off);
        }).await.unwrap();

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn handoff_classic_uses_250ms_preroll() {
        let dir = std::env::temp_dir().join(format!("jarvis-classic-handoff-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let journal = std::sync::Arc::new(super::Journal::default());
        struct CapSess(super::super::session::Dialog, std::sync::Mutex<Vec<Vec<i16>>>);
        impl super::Session for CapSess {
            fn feed(&self, pcm: &[i16]) { self.1.lock().unwrap().push(pcm.to_vec()); }
            fn take_audio(&self) -> Option<std::sync::mpsc::Receiver<Vec<i16>>> { None }
            fn rate(&self) -> usize { 16_000 }
            fn ready(&self, _: std::time::Duration) -> Result<(), String> { Ok(()) }
            fn say(&self, _: &str) -> Result<(), String> { Ok(()) }
            fn close(&self) {}
            fn dialog(&self) -> &super::super::session::Dialog { &self.0 }
        }
        let s = std::sync::Arc::new(CapSess(super::super::session::Dialog::new(journal, "классический", "m"), std::sync::Mutex::default()));
        let sess: std::sync::Arc<dyn super::Session> = s.clone();
        let mut st = super::St::default();
        st.holding = true;
        st.hold = vec![7i16; 320];
        let preroll = vec![3i16; super::RATE * 3];
        let (play_reply, stats) = super::handoff_initial_audio(
            &mut st,
            "classic",
            &preroll,
            std::time::Instant::now(),
            0,
            false,
            &sess,
        );
        assert!(!play_reply);
        assert_eq!(stats.preroll_fed_samples, super::RATE / 4);
        assert_eq!(stats.hold_samples, 320);
        assert_eq!(s.1.lock().unwrap()[0].len(), super::RATE / 4 + 320);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[cfg(feature = "lua")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dialog_events_helper_emits_lifecycle_and_ends_once() {
        let dir = std::env::temp_dir().join(format!("jarvis-events-{}", crate::settings::rand_hex(6)));
        let pdir = dir.join("plugins/ev");
        std::fs::create_dir_all(&pdir).unwrap();
        std::fs::write(
            pdir.join("plugin.json"),
            serde_json::json!({
                "id": "ev", "name": "Ev", "version": "1", "kind": "lua",
                "category": "other", "main": "main.lua", "permissions": ["tools", "events"]
            })
            .to_string(),
        )
        .unwrap();
        std::fs::write(
            pdir.join("main.lua"),
            r#"
            local out = {}
            return {
                on_event = function(ev)
                    local v = ev.reason or ev.source or ev.text
                    if v == nil and ev.interrupted ~= nil then v = tostring(ev.interrupted) end
                    table.insert(out, ev.type .. ':' .. tostring(v or ''))
                end,
                tools = {{
                    name = 'read_events', description = 'r', parameters = {type='object', properties={}},
                    handler = function() return table.concat(out, '|') end,
                }}
            }
            "#,
        )
        .unwrap();
        let host = super::Host::new(dir.clone(), crate::plugins::Hooks::default());
        host.load().await;
        let profile = crate::settings::Settings::default().active_profile();
        {
            let mut events = super::DialogEvents::new(&host, &profile);
            events.listening("слово", Some(0.95));
            events.thinking(Some("привет"));
            events.speaking_start();
            events.speaking_end(false);
            events.ended("stop");
        }
        let log = host.call_tool("read_events", "{}").await.unwrap();
        assert_eq!(
            log,
            "dialog.listening:слово|dialog.thinking:привет|dialog.speaking_start:|dialog.speaking_end:false|dialog.ended:stop"
        );
        host.stop_all().await;
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn quiet_chunk_does_not_end_speaking_while_buffered_playback_is_pending() {
        use std::time::{Duration, Instant};
        let now = Instant::now();
        assert!(super::playback_drained(None, now));
        assert!(!super::playback_drained(Some(now + Duration::from_secs(10)), now));
        assert!(!super::playback_drained(Some(now - Duration::from_millis(100)), now));
        assert!(super::playback_drained(Some(now - super::PLAYBACK_TAIL_GRACE), now));
        assert!(super::playback_drained(Some(now - Duration::from_secs(1)), now));
    }

    #[tokio::test]
    async fn prune_keeping_preserves_pinned_ha_phrase_files_over_budget() {
        let dir = std::env::temp_dir().join(format!("jarvis-pinprune-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let engine = new_test_engine(&dir);

        let prof = crate::settings::Profile {
            id: "eleven".into(),
            name: "ElevenLabs".into(),
            mode: "classic".into(),
            tts_engine: "elevenlabs".into(),
            tts_voice: "EXAVITQu4vr4xnSDxMaL".into(),
            ..Default::default()
        };
        let phrase = "Закреплённая фраза";
        let pinned_name = engine.ha_phrase_cache_filename(&prof, phrase).unwrap();
        engine
            .store
            .update(|s| -> std::io::Result<()> {
                s.ha_phrases.push(crate::settings::HaPhrase {
                    id: "pinned_1".into(),
                    name: "Закреплённая".into(),
                    text: phrase.into(),
                    profile_id: "eleven".into(),
                    cache_file: pinned_name.clone(),
                    ..Default::default()
                });
                Ok(())
            })
            .unwrap();

        let hp_dir = dir.join("ha-phrases");
        std::fs::create_dir_all(&hp_dir).unwrap();
        let pinned_path = hp_dir.join(&pinned_name);
        let unpinned_old = hp_dir.join("0000000000000000.pcm");
        let newest_path = hp_dir.join("ffffffffffffffff.pcm");
        let big_pcm = vec![2500i16; 24_000];
        let encoded = super::voice_preview::Sample { rate: 24_000, boost: 1.0, pcm: big_pcm }.encode();
        std::fs::write(&pinned_path, &encoded).unwrap();
        std::fs::write(&unpinned_old, &encoded).unwrap();
        std::fs::write(&newest_path, &encoded).unwrap();

        let keep = engine.pinned_ha_phrase_files();
        assert!(keep.contains(std::ffi::OsStr::new(&pinned_name)));
        // Budget fits only newest_path; pinned_path must survive while unpinned_old is pruned.
        super::voice_preview::prune_keeping(&hp_dir, &newest_path, &keep, encoded.len() as u64);
        assert!(pinned_path.exists());
        assert!(newest_path.exists());
        assert!(!unpinned_old.exists());
        assert!(engine.ha_phrase_file_info(&pinned_name).is_some());

        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn actively_talking_distinguishes_aborted_busy_sessions() {
        let dir = std::env::temp_dir().join(format!("jarvis-acttalk-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let engine = new_test_engine(&dir);

        assert!(!engine.actively_talking());
        {
            let mut st = engine.st.lock().unwrap();
            st.busy = true;
            st.aborted = false;
        }
        assert!(engine.talking());
        assert!(engine.actively_talking());
        {
            let mut st = engine.st.lock().unwrap();
            st.aborted = true;
        }
        assert!(engine.talking());
        assert!(!engine.actively_talking());

        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn add_local_and_match_ha_phrase_handles_case_yo_punct_and_wake_word() {
        let dir = std::env::temp_dir().join(format!("jarvis-haphmatch-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let engine = new_test_engine(&dir);

        assert_eq!(engine.match_ha_phrase("Включи свет в коридоре"), None);
        engine.add_local_phrases(&[
            "  Включи свет в коридоре! ".into(),
            "Ёлка, зажгись".into(),
            "включи свет в коридоре".into(),
        ]);

        assert_eq!(
            engine.match_ha_phrase("включи свет в коридоре").as_deref(),
            Some("включи свет в коридоре")
        );
        assert_eq!(
            engine.match_ha_phrase("Джарвис, включи свет в коридоре!").as_deref(),
            Some("включи свет в коридоре")
        );
        assert_eq!(
            engine.match_ha_phrase("Елка зажгись").as_deref(),
            Some("ёлка зажгись")
        );
        assert_eq!(engine.match_ha_phrase("выключи свет в коридоре"), None);

        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn watch_alice_player_frames_filter_dedupe_and_ignore_alice_music() {
        assert_eq!(
            super::parse_alice_player_frame("[info] Parsed frames=[personal_assistant.scenarios.player.pause]"),
            Some("pause")
        );
        assert_eq!(
            super::parse_alice_player_frame("[info] Parsed frames=[foo, personal_assistant.scenarios.player.continue]"),
            Some("resume")
        );
        assert_eq!(
            super::parse_alice_player_frame("[info] Parsed frames=[personal_assistant.scenarios.player.next_track]"),
            Some("next")
        );
        assert_eq!(
            super::parse_alice_player_frame("[info] Parsed frames=[personal_assistant.scenarios.player.previous_track]"),
            Some("prev")
        );
        assert_eq!(
            super::parse_alice_player_frame("[info] Parsed frames=[personal_assistant.scenarios.player.like]"),
            Some("like")
        );
        assert_eq!(
            super::parse_alice_player_frame("[info] Parsed frames=[personal_assistant.scenarios.player.dislike]"),
            Some("dislike")
        );
        assert_eq!(
            super::parse_alice_player_frame("[info] Parsed frames=[personal_assistant.scenarios.music_play]"),
            None
        );

        assert!(super::is_jarvis_alice_log("routeDirective foo via AliceCapability, vins=jarvis-123"));
        assert!(super::is_jarvis_alice_log("requestId=jarvis-123"));
        assert!(!super::is_jarvis_alice_log("routeDirective foo via AliceCapability, vins=95d7cf7d"));

        assert!(super::should_handle_alice_player_op("pause", true, false, false));
        assert!(!super::should_handle_alice_player_op("pause", false, false, false));
        assert!(super::should_handle_alice_player_op("resume", false, true, false));
        assert!(!super::should_handle_alice_player_op("resume", false, true, true));
        assert!(!super::should_handle_alice_player_op("resume", false, false, false));
        assert!(super::should_handle_alice_player_op("next", false, true, false));
        assert!(super::should_handle_alice_player_op("prev", false, true, false));
        assert!(super::should_handle_alice_player_op("like", true, false, false));
        assert!(super::should_handle_alice_player_op("like", false, true, false));
        assert!(!super::should_handle_alice_player_op("like", false, true, true));
        assert!(super::should_handle_alice_player_op("dislike", true, false, false));
        assert!(super::should_handle_alice_player_op("dislike", false, true, false));
        assert!(!super::should_handle_alice_player_op("dislike", false, false, false));

        let dir = std::env::temp_dir().join(format!("jarvis-mcmd-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let engine = new_test_engine(&dir);
        assert!(engine.claim_voice_music_transport("pause"));
        assert!(!engine.claim_voice_music_transport("pause"));
        assert!(engine.claim_voice_music_transport("next"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn instructions_append_delegation_rule_only_for_chatgpt_live() {
        let dir = std::env::temp_dir().join(format!("jarvis-instr-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let engine = new_test_engine(&dir);
        let s = engine.store.get();

        let chatgpt_live = crate::settings::Profile {
            engine: "chatgpt".into(),
            mode: "live".into(),
            ..Default::default()
        };
        let chatgpt_classic = crate::settings::Profile {
            engine: "chatgpt".into(),
            mode: "classic".into(),
            ..Default::default()
        };
        let gemini_live = crate::settings::Profile {
            engine: "gemini".into(),
            mode: "live".into(),
            ..Default::default()
        };

        let cg_voice = engine.voice_instructions(&s, &chatgpt_live);
        assert!(cg_voice.ends_with(crate::rules::CHATGPT_LIVE_DELEGATION_RULES));
        assert!(!engine.instructions(&s, &chatgpt_live).contains("через delegation"));
        assert!(!engine.voice_instructions(&s, &chatgpt_classic).contains("через delegation"));
        assert!(!engine.voice_instructions(&s, &gemini_live).contains("через delegation"));

        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn spot_volume_is_ignored_while_model_speaks_after_wake_window() {
        assert!(super::should_ignore_spot_volume(true, true, false));
        assert!(!super::should_ignore_spot_volume(true, true, true));
        assert!(!super::should_ignore_spot_volume(true, false, false));
        assert!(!super::should_ignore_spot_volume(false, true, false));
        assert!(!super::should_ignore_spot_volume(false, false, false));
    }

    #[test]
    fn command_spotter_hears_music_without_our_mic_boost() {
        let raw = [5623i16, -5623, 0, 32767];
        // +15 дБ на Миди под музыку: распознаватель получает звук как без усиления.
        let quiet = super::spot_feed_input(&raw, 15, true).unwrap();
        assert!((quiet[0] - 1000).abs() <= 1 && (quiet[1] + 1000).abs() <= 1, "{quiet:?}");
        assert_eq!(quiet[2], 0);
        // Разговор, нет музыки или нет усиления — звук не трогаем.
        assert!(super::spot_feed_input(&raw, 15, false).is_none());
        assert!(super::spot_feed_input(&raw, 0, true).is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn voice_set_current_track_as_default_alarm_intercepts_and_updates_settings() {
        use std::sync::Arc;
        struct DummySession {
            dialog: crate::session::Dialog,
        }
        impl crate::session::Session for DummySession {
            fn feed(&self, _pcm: &[i16]) {}
            fn take_audio(&self) -> Option<std::sync::mpsc::Receiver<Vec<i16>>> { None }
            fn rate(&self) -> usize { 24_000 }
            fn ready(&self, _timeout: std::time::Duration) -> Result<(), String> { Ok(()) }
            fn say(&self, _text: &str) -> Result<(), String> { Ok(()) }
            fn close(&self) {}
            fn dialog(&self) -> &crate::session::Dialog { &self.dialog }
        }

        let dir = std::env::temp_dir().join(format!("jarvis-alarm-voice-{}", crate::settings::rand_hex(6)));
        std::fs::create_dir_all(&dir).unwrap();
        let engine = new_test_engine(&dir);
        engine.music.event_from(
            "yandex-music",
            "music.state",
            serde_json::json!({
                "playing": true,
                "active": true,
                "cur": {
                    "ID": "67890",
                    "Title": "Группа крови",
                    "Author": "КИНО",
                    "Url": "https://music.yandex.ru/album/12345/track/67890"
                }
            }),
        );
        let sess: Arc<dyn crate::session::Session> = Arc::new(DummySession {
            dialog: crate::session::Dialog::new(Arc::new(super::Journal::default()), "gemini", "gemini-live"),
        });

        let eng = engine.clone();
        let s = sess.clone();
        let res = tokio::task::spawn_blocking(move || {
            eng.handle(&s, "поставь эту песню на стандарт как будильник", "модель")
        })
        .await
        .unwrap();
        assert_eq!(
            res,
            super::HandleResult::DoneSay("Поставил «КИНО — Группа крови» на будильник по умолчанию.".into())
        );
        assert_eq!(
            engine.store.get().alarm_stream_url,
            "https://music.yandex.ru/album/12345/track/67890"
        );
        let _ = std::fs::remove_dir_all(dir);
    }
}
