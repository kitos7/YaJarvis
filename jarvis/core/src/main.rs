//! jarvis — голосовой ассистент «Джарвис» целиком на Яндекс Станции: без своего сервера.
//! Голосовые движки, YouTube и подключения устанавливаются отдельными пакетами.
#![recursion_limit = "256"]

mod alice;
mod alice_music;
mod phrasespot;
mod launchpatch;
mod audio;
mod bio;
mod bluetooth;
mod chatgpt;
mod chatgpt_accounts;
mod live_stats;
mod buttons;
mod sounds;
mod speakervol;
mod cmdspot;
mod counter;
mod memory;
mod mp3_stream;
mod music;
mod engine;
mod fastcmd;
mod hardware;
mod jlog;
mod journal;
mod led;
mod led_pattern;
mod llm;
mod mdns;
mod gemini;
mod gemini_pool;
mod voice_error;
mod cloud_voice;
mod classic_voice;
mod net;
mod plugins;
mod quasar_state;
mod rules;
mod session;
mod settings;
mod timers;
mod tools;
mod updates;
mod telemetry;
mod vpn;
mod vpn_sub;
mod vqe_ctl;
mod wake;
mod wake_profiles;
mod training_io;
mod web;
mod wifi;
mod wifi_ap;

use serde_json::{Value, json};
use std::{path::PathBuf, sync::Arc};

pub const DEFAULT_REPO: &str = match option_env!("JARVIS_REPO") {
    Some(r) => r,
    None => "newfpv/YaJarvis",
};

pub fn version() -> &'static str {
    option_env!("JARVIS_VERSION").unwrap_or("dev")
}

/// Флаги как у Go-версии: -data, -mic, -listen (jarvisd.sh запускает с ними).
struct Flags {
    data: PathBuf,
    mic: PathBuf,
    listen: String,
    listen_explicit: bool,
}

fn flags() -> Flags {
    let mut f = Flags {
        data: "/data/opt/jarvisd".into(),
        mic: "/tmp/jarvisd/mic.sock".into(),
        listen: ":8080".into(),
        listen_explicit: false,
    };
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        let a = a.trim_start_matches('-');
        let (k, v) = match a.split_once('=') {
            Some((k, v)) => (k.to_string(), Some(v.to_string())),
            None => (a.to_string(), None),
        };
        let mut val = || v.clone().or_else(|| args.next()).unwrap_or_default();
        match k.as_str() {
            "data" => f.data = val().into(),
            "mic" => f.mic = val().into(),
            "listen" => {
                f.listen = val();
                f.listen_explicit = true;
            }
            _ => {}
        }
    }
    if !f.listen_explicit
        && let Ok(custom) = std::fs::read_to_string(f.data.join("listen"))
        && !custom.trim().is_empty()
    {
        f.listen = custom.trim().to_string();
        f.listen_explicit = true;
    }
    f
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("module-manifest") {
        let id = std::env::args().nth(2).unwrap_or_default();
        if let Some(m) = plugins::modules::manifests().into_iter().find(|m| m.id == id) {
            println!("{}", serde_json::to_string(&m).expect("манифест модуля"));
            return;
        }
        eprintln!("Модуля нет в сборке");
        std::process::exit(1);
    }
    if std::env::args().nth(1).as_deref() == Some("core-info") {
        let image = jarvis_station::Image { format: jarvis_station::IDENTITY.into(), version: version().into(),
            arch: jarvis_station::arch().into(), modules: plugins::compiled_modules() };
        println!("{}", serde_json::to_string(&image).unwrap());
        return;
    }
    if std::env::args().nth(1).as_deref() == Some("patch-launch") {
        let args: Vec<_> = std::env::args().skip(2).collect();
        let result = if args.len() == 4 {
            launchpatch::patch(&args[0], &args[1], &args[2], &args[3])
        } else {
            Err("usage: jarvis patch-launch <launch.json> <out.json> <vqe_tap.so> <mic.sock>".into())
        };
        if let Err(error) = result { eprintln!("{error}"); std::process::exit(1); }
        return;
    }
    if std::env::args().nth(1).as_deref() == Some("modules") {
        println!("{}", serde_json::to_string(&plugins::compiled_modules()).expect("список модулей"));
        return;
    }
    if std::env::args().nth(1).as_deref() == Some("version") {
        println!("{}", version());
        return;
    }
    if std::env::args().nth(1).as_deref() == Some("play-sound") {
        let name = std::env::args().nth(2).unwrap_or_else(|| "turn-on".into());
        let kind = match name.as_str() {
            "turn-on" | "on" => sounds::Sound::TurnOn,
            "turn-off" | "off" => sounds::Sound::TurnOff,
            "volume" | "vol" => sounds::Sound::Volume,
            "timer" => sounds::Sound::Timer,
            "bt-on" => sounds::Sound::BtOn,
            "bt-off" => sounds::Sound::BtOff,
            "error" | "err" => sounds::Sound::Error,
            _ => sounds::Sound::TurnOn,
        };
        let s = sounds::load(kind, sounds::NATIVE_RATE);
        println!(
            "sound={name} native={} rate={} samples={} dur={:.3}s",
            s.native,
            s.rate,
            s.pcm.len(),
            s.pcm.len() as f64 / s.rate.max(1) as f64
        );
        let p = audio::Player::new(std::path::Path::new("/data/opt/jarvisd"), Box::new(|| 50), Box::new(|| 1.0));
        if let Err(e) = p.start(s.rate) {
            eprintln!("player start failed: {e}");
            std::process::exit(1);
        }
        p.set_direct(s.native);
        for chunk in s.pcm.chunks((s.rate / 5).max(1)) {
            if let Err(e) = p.write(chunk) {
                eprintln!("player write failed: {e}");
                p.stop(true);
                std::process::exit(1);
            }
        }
        let wait = std::time::Duration::from_secs(((s.pcm.len() / s.rate.max(1)) as u64).saturating_add(2));
        p.finish(wait);
        return;
    }
    if std::env::args().nth(1).as_deref() == Some("play-wifi-prompt") {
        let name = std::env::args().nth(2).unwrap_or_else(|| "ok".into());
        let kind = match name.as_str() {
            "no-conn" | "no_conn" => sounds::WifiPrompt::NoConn,
            "ap-ready" | "ap_ready" => sounds::WifiPrompt::ApReady,
            "connecting" => sounds::WifiPrompt::Connecting,
            "fail" => sounds::WifiPrompt::Fail,
            _ => sounds::WifiPrompt::Ok,
        };
        let s = sounds::load_wifi_prompt(kind, sounds::NATIVE_RATE).unwrap_or_else(|e| {
            eprintln!("decode failed: {e}");
            std::process::exit(1);
        });
        println!(
            "wifi-prompt={name} rate={} samples={} dur={:.3}s",
            s.rate,
            s.pcm.len(),
            s.pcm.len() as f64 / s.rate.max(1) as f64
        );
        let p = audio::Player::new(std::path::Path::new("/data/opt/jarvisd"), Box::new(|| 50), Box::new(|| 1.0));
        if let Err(e) = p.start(s.rate) {
            eprintln!("player start failed: {e}");
            std::process::exit(1);
        }
        p.set_direct(true);
        for chunk in s.pcm.chunks((s.rate / 5).max(1)) {
            if let Err(e) = p.write(chunk) {
                eprintln!("player write failed: {e}");
                p.stop(true);
                std::process::exit(1);
            }
        }
        let wait = std::time::Duration::from_secs(((s.pcm.len() / s.rate.max(1)) as u64).saturating_add(3));
        p.finish(wait);
        return;
    }
    if std::env::args().nth(1).as_deref() == Some("play-wifi-ip") {
        let raw_ip = std::env::args().nth(2).unwrap_or_else(|| "192.168.1.100".into());
        let ip: std::net::Ipv4Addr = raw_ip.parse().unwrap_or_else(|e| {
            eprintln!("bad ipv4 '{raw_ip}': {e}");
            std::process::exit(1);
        });
        let port: u16 = std::env::args()
            .nth(3)
            .map(|p| {
                p.parse().unwrap_or_else(|e| {
                    eprintln!("bad port '{p}': {e}");
                    std::process::exit(1);
                })
            })
            .unwrap_or(8080);
        let s = sounds::compose_wifi_connected_ip(ip, port, sounds::NATIVE_RATE).unwrap_or_else(|e| {
            eprintln!("compose failed: {e}");
            std::process::exit(1);
        });
        println!(
            "wifi-ip={ip}:{port} rate={} samples={} dur={:.3}s",
            s.rate,
            s.pcm.len(),
            s.pcm.len() as f64 / s.rate.max(1) as f64
        );
        let p = audio::Player::new(std::path::Path::new("/data/opt/jarvisd"), Box::new(|| 50), Box::new(|| 1.0));
        if let Err(e) = p.start(s.rate) {
            eprintln!("player start failed: {e}");
            std::process::exit(1);
        }
        p.set_direct(s.native);
        for chunk in s.pcm.chunks((s.rate / 5).max(1)) {
            if let Err(e) = p.write(chunk) {
                eprintln!("player write failed: {e}");
                p.stop(true);
                std::process::exit(1);
            }
        }
        let wait = std::time::Duration::from_secs(((s.pcm.len() / s.rate.max(1)) as u64).saturating_add(4));
        p.finish(wait);
        return;
    }
    jlog::init();
    let f = flags();
    // проверка слова на колонке без микрофона: jarvis wake-check -data /data/opt/jarvisd файл.wav…
    if std::env::args().nth(1).as_deref() == Some("wake-check") {
        let store = settings::Store::open(f.data.join("settings.json")).expect("настройки");
        for a in std::env::args().skip(2).filter(|a| a.ends_with(".wav") || a.ends_with(".raw")) {
            print!("{a}: ");
            if let Err(e) = wake::check_file(&f.data, std::path::Path::new(&a), &store) {
                println!("{e}");
            }
        }
        return;
    }
    // проверка разговора без живого микрофона: jarvis mic-send сокет файл.wav — звук в сокет в реальном времени
    #[cfg(unix)]
    if std::env::args().nth(1).as_deref() == Some("mic-send") {
        let a: Vec<String> = std::env::args().skip(2).collect();
        if let Err(e) = audio::send_wav(std::path::Path::new(&a[0]), std::path::Path::new(&a[1])) {
            println!("{e}");
        }
        return;
    }
    log::info!("jarvis {} (ядро на Rust)", version());
    if let Err(e) = web::backup::recover(&f.data) {
        log::error!("Ошибка восстановления резервной копии: {e}");
        std::process::exit(1);
    }
    let store = match settings::Store::open(f.data.join("settings.json")) {
        Ok(s) => s,
        Err(e) => {
            log::info!("настройки: {e}");
            std::process::exit(1);
        }
    };
    jlog::set_timezone(&store.with(|s| s.timezone.clone()));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(8)
        .thread_stack_size(if cfg!(debug_assertions) { 2 * 1024 * 1024 } else { 1024 * 1024 })
        .enable_all()
        .build()
        .expect("tokio");
    rt.block_on(run(f, store));
}

/// Город, комната, язык, модель колонки — плагинам при запуске.
fn info(store: &settings::Store) -> Value {
    store.with(|s| {
        let p = s.active_profile();
        json!({"city": s.city, "timezone": s.timezone, "room": s.speaker_room, "language": s.language,
               "model": hardware::station_model().id, "assistant": p.name})
    })
}

async fn run(f: Flags, store: settings::Store) {
    let proxy = vpn::Proxy::new(store.clone());
    let music = Arc::new(music::Music::default());
    {
        let music = music.clone();
        speakervol::set_duck_wanted(move || music.alice.lock().unwrap().playing() && !music.state().playing);
    }
    let host_cell: Arc<std::sync::OnceLock<std::sync::Weak<plugins::Host>>> = Arc::default();
    let engine_cell: Arc<std::sync::OnceLock<std::sync::Weak<engine::Engine>>> = Arc::default();
    let svc = {
        let (store, proxy, data, cell) = (store.clone(), proxy.clone(), f.data.clone(), host_cell.clone());
        let st2 = store.clone();
        Arc::new(plugins::coresvc::CoreServices {
            store,
            proxy,
            data_dir: data,
            info: Box::new(move || info(&st2)),
            official: Box::new(move |id| cell.get().and_then(|w| w.upgrade()).is_some_and(|h| h.official(id))),
        })
    };
    let hooks = {
        let st = store.clone();
        let svc = svc.clone();
        plugins::Hooks {
            network: {let proxy=proxy.clone();Box::new(move ||proxy.network_reply("plugins"))},
            request: Box::new(move |id, method, params| {
                let svc = svc.clone();
                Box::pin(async move {
                    if id == "chatgpt" && method == "voice.brain" {
                        if !(svc.official)(&id) {
                            return Err("official plugin required".into());
                        }
                        return chatgpt::brain_request(params).await;
                    }
                    tokio::task::spawn_blocking(move || svc.call(&id, &method, &params)).await.unwrap_or_else(|e| Err(e.to_string()))
                })
            }),
            alice: Box::new(|text, silent| Box::pin(async move { tokio::task::spawn_blocking(move || alice::text(&text, silent).is_ok()).await.unwrap_or(false) })),
            say: {
                let cell = engine_cell.clone();
                Box::new(move |text| {
                    // плагин просит сказать вслух (напоминание, ответ на событие): голосом ассистента
                    if let Some(e) = cell.get().and_then(std::sync::Weak::upgrade) {
                        let _ = std::thread::Builder::new().name("say".into()).stack_size(512 * 1024).spawn(move || e.say_text(&text));
                    }
                })
            },
            info: Box::new(move || info(&st)),
            ask: {
                let cell = engine_cell.clone();
                Box::new(move |plugin_id, text, speak| {
                    let cell = cell.clone();
                    Box::pin(async move {
                        let e = cell.get().and_then(std::sync::Weak::upgrade).ok_or("Движок ещё запускается")?;
                        e.text_turn_reply(text, speak, Some(plugin_id)).await
                    })
                })
            },
            transcribe: {
                let cell = engine_cell.clone();
                Box::new(move |audio_b64, format, language| {
                    let cell = cell.clone();
                    Box::pin(async move {
                        let e = cell.get().and_then(std::sync::Weak::upgrade).ok_or("Движок ещё запускается")?;
                        e.transcribe_audio(&audio_b64, &format, language.as_deref()).await
                    })
                })
            },
            event: {
                let music = music.clone();
                let engine = engine_cell.clone();
                Box::new(move |manifest, name, data| {
                    if manifest.id=="chatgpt" && name=="voice.event"{chatgpt::module_voice_event(data.clone());}
                    if manifest.provides("youtube") || manifest.provides("music") {
                        let was_playing = music.state().playing;
                        let next = (name == "music.related_end").then(|| data.as_str().map(str::to_owned)).flatten();
                        music.event_from(&manifest.id, name, data);
                        if let Some(e) = engine.get().and_then(std::sync::Weak::upgrade) {
                            if let Some(id) = next {
                                tokio::spawn(e.offer_next(id));
                            } else if !was_playing && music.state().playing && music.alice.lock().unwrap().playing() {
                                let music = music.clone();
                                tokio::spawn(async move { let _ = music.alice_control("pause", &Value::Null).await; });
                            }
                        }
                    }
                })
            },
            ..Default::default()
        }
    };
    let host = plugins::Host::new(f.data.clone(), hooks);
    let _ = host_cell.set(Arc::downgrade(&host));
    {
        let (host, proxy, store) = (host.clone(), proxy.clone(), store.clone());
        let installing = std::env::var_os("JARVIS_INSTALL_MODULE").is_some();
        if installing {
            host.load().await;
        }
        tokio::spawn(async move {
            if !installing {
                host.load().await;
            }
            tokio::spawn(proxy.run(host.clone()));
            host.clone().restore_pending_plugins().await;
            vpn_sub::revalidate_cached_tcp_tls(&host, &store).await;
        });
    }
    {
        let host = host.clone();
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            host.stop_all().await;
            std::process::exit(0);
        });
    }
    #[cfg(unix)]
    {
        let host = host.clone();
        tokio::spawn(async move {
            if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                s.recv().await;
                log::info!("завершаюсь: останавливаю плагины");
                host.stop_all().await;
                std::process::exit(0);
            }
        });
    }
    // микрофон и слово «Джарвис»
    let mic = {
        let st = store.clone();
        audio::Mic::new(f.mic.clone(), Box::new(move || st.mic_gain_db()))
    };
    if cfg!(unix) {
        mic.clone().run();
    }
    #[cfg(unix)]
    alice::watch_mic(mic.clone());
    alice::watch_voice_activity();
    let (listener, det) = wake::Listener::new(&f.data, &store, host.wake_training());
    let player = {
        let st = store.clone();
        let sg = engine_cell.clone();
        audio::Player::new(
            &f.data,
            Box::new(move || st.voice_volume()),
            Box::new(move || {
                let smart = sg.get().and_then(std::sync::Weak::upgrade).map_or(1.0, |e| e.smart_gain());
                speakervol::voice_trim(speakervol::speaker_level()) * smart
            }),
        )
    };
    let leds = {
        let st = store.clone();
        let l = led::Leds::new(Box::new(move || st.led_for()));
        let st_clock = store.clone();
        l.set_clock_source(Box::new(move || {
            let local_clock = st_clock.with(|s| s.standalone_clock || s.standalone_no_alice);
            // Режим без Алисы вступает в силу при запуске. Пока работает штатный
            // голосовой процесс Алисы, он продолжает рисовать часы и должен сохранять управление.
            if !local_clock || alice::voice_daemon_running() {
                return None;
            }
            let now = st_clock.with(|s| s.now());
            Some((now.hour() as u8, now.minute() as u8))
        }));
        l
    };
    let timers = timers::Timers::open(f.data.join("timers.json"));
    vqe_ctl::ensure_station_helpers(&f.data);
    let bio = Arc::new(bio::BioStore::open(&f.data));
    let raw_mic = audio::spawn_raw_mic(f.mic.with_file_name("raw_mic.sock"));
    tokio::spawn(chatgpt::warm_loop(host.clone(), store.clone()));
    let journal = Arc::new(journal::Journal::default());
    let memory = {
        let (a, b) = (store.clone(), store.clone());
        memory::Memory::load(f.data.join("chatgpt-chat.json"), Box::new(move || !a.with(|s| s.memory.off)), Box::new(move || b.now()))
    };
    {
        let m = memory.clone();
        *journal.on_remember.lock().unwrap() = Some(Box::new(move |t: journal::Turn| {
            if !t.model.is_empty() {
                m.add(&t.text, &t.answer); // разговор с моделью — в общую память, какой бы ассистент ни отвечал
            } else if !t.answer.is_empty() && memory::worthy(&t.answer) {
                m.add(&t.text, &format!("[{}]", t.answer)); // выполнено без модели — модель тоже должна знать
            }
        }));
    }
    let mut tools = tools::Tools::new(host.clone(), store.clone());
    tools.on_profile_switch = {
        let (st, l) = (store.clone(), leds.clone());
        Some(Arc::new(move || l.configure(&st.with(|s| s.led_for()))))
    };
    tools.memory = Some(memory.clone());
    tools.timers = Some(timers.clone());
    for (target, queue) in [(&mut tools.music, false), (&mut tools.music_queue, true)] {
        let (music, host) = (music.clone(), host.clone());
        *target = Some(Arc::new(move |q, source| {
            let (music, host) = (music.clone(), host.clone());
            Box::pin(async move { music.play_with_source(&host, &q, source.as_deref(), queue).await })
        }));
    }
    tools.music_ctl = Some({
        let (music, host) = (music.clone(), host.clone());
        Arc::new(move |text| {
            let (music, host) = (music.clone(), host.clone());
            Box::pin(async move { music.control(&host, &text).await.unwrap_or_else(|| "Команда НЕ выполнена: музыка не играет или команда не распознана. Не говори, что выключил. Чтобы выключить, передай command «стоп»; пауза — «пауза»; дальше — «продолжи».".into()) })
        })
    });
    tools.music_fast=Some({let (music,host)=(music.clone(),host.clone());Arc::new(move|text|{let (music,host)=(music.clone(),host.clone());Box::pin(async move{music.control(&host,&text).await})})});
    tools.set_default_alarm_music = Some({
        let (music, host, store, data) = (music.clone(), host.clone(), store.clone(), f.data.clone());
        Arc::new(move || {
            let (music, host, store, data) = (music.clone(), host.clone(), store.clone(), data.clone());
            Box::pin(async move {
                music::set_current_track_as_default_alarm(&music, &host, &store, &data).await
            })
        })
    });
    tools.music_cancel = Some({
        let (music, host) = (music.clone(), host.clone());
        Arc::new(move || {
            let (music, host) = (music.clone(), host.clone());
            Box::pin(async move { music.cancel_loading(&host).await })
        })
    });
    let tools = Arc::new(tools);
    let engine = engine::Engine::new(
        tokio::runtime::Handle::current(),
        store.clone(),
        host.clone(),
        proxy.clone(),
        mic,
        player,
        leds,
        journal,
        tools,
        listener,
        f.data.clone(),
        music.clone(),
        timers.clone(),
        bio.clone(),
        raw_mic,
    );
    #[cfg(unix)]
    speakervol::restore_saved_volume(&f.data, !store.with(|s| s.standalone_no_alice));
    #[cfg(unix)]
    if store.with(|s| s.standalone_no_alice) {
        led::clear_boot_ring();
    }
    #[cfg(unix)]
    bluetooth::keep_name(store.clone());
    #[cfg(unix)]
    speakervol::watch_night(store.clone(), engine.leds.clone());
    quasar_state::spawn(music.clone());
    let _ = engine_cell.set(Arc::downgrade(&engine));
    {
        let st = store.clone();
        let e_weak = Arc::downgrade(&engine);
        let tm_ring = timers.clone();
        let e_prep = Arc::downgrade(&engine);
        timers.set_on_reminder(Box::new(move |item| {
            let e_prep = e_prep.clone();
            std::thread::Builder::new()
                .name("reminder-tts".into())
                .stack_size(512 * 1024)
                .spawn(move || {
                    if let Some(e) = e_prep.upgrade() {
                        e.prepare_reminder(&item);
                    }
                })
                .ok();
        }));
        timers.start(
            move || st.with(|s| s.now()),
            move |item| {
                log::info!("таймер/будильник сработал: {:?} «{}»", item.kind, item.label);
                let Some(e) = e_weak.upgrade() else { return };
                if item.kind == timers::Kind::Reminder {
                    e.remind(&item);
                    return;
                }
                while tm_ring.is_ringing() && e.talking() {
                    std::thread::sleep(std::time::Duration::from_millis(200));
                }
                if !tm_ring.is_ringing() {
                    return;
                }
                e.leds.set(led::Mode::Alarm);
                let alarm_ramp = (item.kind == timers::Kind::Alarm).then(|| {
                    engine::AlarmRamp::start(
                        tm_ring.clone(),
                        item.effective_volume(),
                        item.fade_in_s,
                    )
                });
                let ramp_handle = alarm_ramp.as_ref().map(|r| r.handle());
                if item.kind == timers::Kind::Alarm {
                    let stream_url = if !item.stream_url.trim().is_empty() {
                        item.stream_url.clone()
                    } else if !crate::sounds::has_custom_alarm_sound_for(&e.data, Some(&item.id)) {
                        e.store.with(|s| s.alarm_stream_url.clone())
                    } else {
                        String::new()
                    };
                    if !stream_url.trim().is_empty()
                        && let Some(ramp) = ramp_handle.as_ref()
                        && e.play_alarm_stream(&stream_url, ramp)
                    {
                        if !e.talking() {
                            e.leds.set(led::Mode::Off);
                        }
                        return;
                    }
                }
                while tm_ring.is_ringing() {
                    if item.kind == timers::Kind::Alarm
                        && e.play_custom_alarm_for(Some(&item.id), ramp_handle.as_ref())
                    {
                        for _ in 0..5 {
                            if !tm_ring.is_ringing() {
                                break;
                            }
                            std::thread::sleep(std::time::Duration::from_millis(120));
                        }
                        continue;
                    }
                    e.play_timer_chime(ramp_handle.as_ref());
                    for _ in 0..8 {
                        if !tm_ring.is_ringing() {
                            break;
                        }
                        std::thread::sleep(std::time::Duration::from_millis(120));
                    }
                }
                drop(alarm_ramp);
                if !e.talking() {
                    e.leds.set(led::Mode::Off);
                }
            },
        );
    }
    {
        let e = Arc::downgrade(&engine);
        let e_mvol = Arc::downgrade(&engine);
        let e_scale = Arc::downgrade(&engine);
        let vol_store = store.clone();
        music::volume_loop(
            music.clone(),
            host.clone(),
            move || alice::native_voice_active() || e.upgrade().is_some_and(|e| e.ducks_music()),
            move || {
                let base = vol_store.with(|s| s.music_volume);
                e_mvol.upgrade().map_or(base, |e| e.alarm_music_volume(base))
            },
            move || e_scale.upgrade().map_or(1.0, |e| e.alarm_music_gain_scale()),
        );
        let e = Arc::downgrade(&engine);
        music::alice_duck_loop(music, move || e.upgrade().is_some_and(|e| e.ducks_music()));
    }
    memory.set_summarizer(Some(engine.summarizer()));
    engine.run(det);
    let app = web::Web::new(store.clone(), host.clone(), proxy, f.data.clone(), engine, timers, bio);
    app.wifi_setup.spawn_boot_watchdog();
    #[cfg(unix)]
    {
        let app = app.clone();
        buttons::watch_actions(move |act| match act {
            buttons::ButtonAction::PasswordReset => web::buttons_reset(&app),
            buttons::ButtonAction::WifiSetup => {
                if app.engine.mic.is_muted() {
                    app.engine.mic.set_muted(false);
                    app.engine.leds.set_muted(false);
                    let _ = speakervol::set_mute(false);
                    log::info!("кнопка: снял mute микрофона перед настройкой Wi-Fi");
                }
                let mgr = app.wifi_setup.clone();
                app.engine.rt.spawn(async move {
                    mgr.toggle_from_button().await;
                });
            }
            buttons::ButtonAction::MuteToggle => {
                if app.engine.timers.is_ringing() {
                    app.engine.dismiss_timer_button("кнопка");
                    return;
                }
                let muted = !app.engine.mic.is_muted();
                app.engine.mic.set_muted(muted);
                app.engine.leds.set_muted(muted);
                let _ = speakervol::set_mute(muted);
                log::info!("кнопка: микрофон {}", if muted { "выключен (mute)" } else { "включён" });
            }
            buttons::ButtonAction::PlayPause => {
                if app.engine.timers.is_ringing() {
                    app.engine.dismiss_timer_button("кнопка");
                    return;
                }
                let rt = app.engine.rt.clone();
                let app = app.clone();
                rt.spawn(async move {
                    // Телефон по Bluetooth — как на наушниках; иначе музыка Джарвиса.
                    let busy = app.engine.music_playing() || app.engine.music.paused_recently();
                    let bt = tokio::task::spawn_blocking(move || bluetooth::media_button(busy)).await.ok().flatten();
                    if let Some(op) = bt {
                        log::info!("кнопка: Bluetooth-устройство — {}", if op == "pause" { "пауза" } else { "продолжить" });
                        return;
                    }
                    app.engine.music.pause_button(&app.plugins).await;
                });
            }
            buttons::ButtonAction::VolumeUp | buttons::ButtonAction::VolumeDown => {
                if app.store.with(|s| s.standalone_no_alice) || !speakervol::is_alice_available() {
                    let delta = if act == buttons::ButtonAction::VolumeUp { 1 } else { -1 };
                    let next = speakervol::step_volume(delta);
                    app.engine.volume_button_feedback(next);
                }
            }
            buttons::ButtonAction::BluetoothPair => {
                let app = app.clone();
                std::thread::spawn(move || match bluetooth::enable_pairing(None) {
                    Ok(msg) => {
                        app.engine.leds.flash_bluetooth();
                        log::info!("bluetooth: {msg}");
                    }
                    Err(e) => log::info!("bluetooth: {e}"),
                });
            }
        });
    }
    tokio::spawn(counter::run(store.clone(), f.data.clone()));
    if let Err(e) = web::serve(app, &f.listen, f.listen_explicit).await {
        log::info!("веб-настройки: {e}");
        host.stop_all().await;
        std::process::exit(1);
    }
}
