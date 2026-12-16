//! Classic STT → tools/LLM → TTS, without a Go process.
use crate::{plugins::Host,settings::{Settings,Profile},tools::Tools,journal::Journal,session::{Session,Dialog}};
use std::{sync::{Arc,Mutex,atomic::{AtomicBool,AtomicU64,Ordering},mpsc::{Receiver,SyncSender,sync_channel}},time::{Duration,Instant}};
use tokio::sync::mpsc;
use serde_json::json;
use base64::{Engine as _,engine::general_purpose::STANDARD as B64};

// Scoped to one captured utterance, even when a new question interrupts playback.
#[derive(Clone, Copy)]
struct TurnTiming {
    id: u64,
    captured: Instant,
}

impl TurnTiming {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self { id: NEXT.fetch_add(1, Ordering::Relaxed), captured: Instant::now() }
    }

    fn mark(self, stage: &'static str, start: Instant) {
        let now = Instant::now();
        log::info!("classic_latency turn={} stage={} ms={} since_capture_ms={}",
            self.id, stage, now.duration_since(start).as_millis(),
            now.duration_since(self.captured).as_millis());
    }
}

pub struct Classic {
    dialog:Dialog,frames:mpsc::Sender<Vec<i16>>,say:mpsc::Sender<String>,
    out:Mutex<Option<SyncSender<Vec<i16>>>>,audio:Mutex<Option<Receiver<Vec<i16>>>>,
    closed:AtomicBool,generation:AtomicU64,interrupted:AtomicBool,stop:tokio::sync::Notify,
    last_failure:Mutex<Option<crate::voice_error::VoiceFailure>>,
}
struct Context {
    host:Arc<Host>,tools:Arc<Tools>,settings:Settings,profile:Profile,instructions:String,phrase:String,
    history:Mutex<Vec<crate::llm::Turn>>,
    gemini_pool:Option<Arc<crate::gemini_pool::GeminiPool>>,
    proxy:Option<Arc<crate::vpn::Proxy>>,
}
impl Classic {
    pub fn open(rt:&tokio::runtime::Handle,host:Arc<Host>,tools:Arc<Tools>,journal:Arc<Journal>,settings:Settings,profile:Profile,instructions:String,phrase:String)->Arc<Self>{
        Self::open_with(rt,host,tools,journal,settings,profile,instructions,phrase,None,None,24.0)
    }
    #[allow(clippy::too_many_arguments)]
    pub fn open_with(rt:&tokio::runtime::Handle,host:Arc<Host>,tools:Arc<Tools>,journal:Arc<Journal>,settings:Settings,profile:Profile,instructions:String,phrase:String,gemini_pool:Option<Arc<crate::gemini_pool::GeminiPool>>,proxy:Option<Arc<crate::vpn::Proxy>>,initial_background:f32)->Arc<Self>{
        if !settings.openai_key.is_empty()
            && (profile.effective_stt_engine() == "openai"
                || matches!(profile.effective_llm_engine(), "openai" | "live"))
            && let Ok(provider) = host.provider("openai")
        {
            rt.spawn(async move {
                let started = Instant::now();
                let result = provider.request("openai", json!({"op":"warm"}), Duration::from_secs(3)).await;
                log::info!("classic_warm connected={} ms={}", result.is_ok(), started.elapsed().as_millis());
            });
        }
        let (out,audio)=sync_channel(64);let (frames,mut input)=mpsc::channel(64);let (say,mut messages)=mpsc::channel(8);
        let model={let m=profile.effective_llm_model();let e=profile.effective_llm_engine();if !m.is_empty(){m}else if !e.is_empty(){e}else{&profile.backend_model}};
        let me=Arc::new(Self{dialog:Dialog::new(journal,"классический",model),frames,say,out:Mutex::new(Some(out)),audio:Mutex::new(Some(audio)),closed:AtomicBool::new(false),generation:AtomicU64::new(0),interrupted:AtomicBool::new(false),stop:tokio::sync::Notify::new(),last_failure:Mutex::new(None)});
        let single_reply = profile.single_reply;
        let actor=me.clone();let silence_s=profile.effective_stt_silence_s();let boost_db=settings.mic_boost_db;let context=Arc::new(Context{host,tools,settings,profile,instructions,phrase,history:Mutex::new(Vec::new()),gemini_pool,proxy});
        rt.spawn(async move {
            let mut vad=Capture::new(silence_s,initial_background,boost_db);let mut tasks=tokio::task::JoinSet::new();
            loop {tokio::select! {
                biased;
                _=actor.stop.notified()=>break,
                Some(text)=messages.recv()=>{
                    tasks.abort_all();let generation=actor.generation.fetch_add(1,Ordering::SeqCst)+1;
                    let me=actor.clone();let context=context.clone();tasks.spawn(async move{me.speak(&context,&text,generation,None).await});
                },
                result=tasks.join_next(),if !tasks.is_empty()=>{
                    actor.dialog.working(-1);
                    if single_reply && matches!(result, Some(Ok(_))) {
                        actor.dialog.provider_turn_complete();
                    }
                    if let Some(Ok(Err(error)))=result {
                        actor.dialog.finish_turn(&error);
                        if actor.last_failure.lock().unwrap().is_some() {
                            break;
                        }
                    }
                },
                Some(pcm)=input.recv()=>{
                    if single_reply && actor.dialog.followups_blocked() {
                        continue;
                    }
                    // Quasar plays outside the normal PCM echo guard. Its own
                    // voice must not start a turn and abort the current reply.
                    if crate::alice::reply_in_progress() {
                        if vad.in_speech() || !vad.preroll.is_empty() {
                            vad = Capture::new(silence_s, initial_background, boost_db);
                        }
                        continue;
                    }
                    let (started,finished)=vad.feed_chunks(&pcm);
                    if vad.speaking {
                        actor.dialog.heard_input(std::time::Instant::now());
                    }
                    if started && !tasks.is_empty() {
                        tasks.abort_all();
                        actor.generation.fetch_add(1,Ordering::SeqCst);
                        actor.interrupted.store(true,Ordering::SeqCst);
                    }
                    for utt in finished {
                        if single_reply {
                            actor.dialog.block_followups();
                        }
                        let me=actor.clone();let context=context.clone();let generation=actor.generation.load(Ordering::SeqCst);
                        let timing = TurnTiming::new();
                        log::info!("classic_latency turn={} silence_limit_ms={} audio_ms={}",
                            timing.id, vad.silence_limit / 16, utt.len() / 16);
                        actor.dialog.working(1);tasks.spawn(async move{me.turn(&context,utt,generation,timing).await});
                        if single_reply {
                            break;
                        }
                    }
                },
            }}
            tasks.shutdown().await;actor.out.lock().unwrap().take();
        });me
    }
    fn record_failure(&self, context: &Context, provider: &str, stage: crate::voice_error::Stage, err: &str) {
        let vpn_blocked = context.proxy.as_ref().is_some_and(|p| matches!(p.route(provider), crate::vpn::Route::Blocked(_)));
        *self.last_failure.lock().unwrap() = Some(crate::voice_error::classify(provider, stage, err, None, vpn_blocked));
    }
    async fn turn(&self,context:&Context,pcm:Vec<i16>,generation:u64,timing:TurnTiming)->Result<(),String>{
        let stt=context.profile.effective_stt_engine();
        let started = std::time::Instant::now();
        let wav_b64=B64.encode(wav(&pcm));
        let response=match stt {
            "openai"|"elevenlabs"=>{
                let key=if stt=="openai"{&context.settings.openai_key}else{&context.settings.elevenlabs_key};
                let model=crate::settings::batch_stt_model(stt,&context.profile.stt_model);
                match context.host.provider(stt)?.request(stt,json!({"op":"stt","key":key,"model":model,"language":context.settings.language,"audio":wav_b64}),Duration::from_secs(45)).await {
                    Ok(v) => v,
                    Err(e) => { log::warn!("классический STT ({stt}): {e}"); self.record_failure(context, stt, crate::voice_error::Stage::Connect, &e); return Err(e); }
                }
            },
            id=>match context.host.plugin_stt(id,json!({"audio_b64":wav_b64,"format":"wav","rate":16000,"model":context.profile.stt_model,"language":context.settings.language})).await {
                Ok(v) => v,
                Err(e) => { log::warn!("классический STT ({id}): {e}"); self.record_failure(context, id, crate::voice_error::Stage::Connect, &e); return Err(e); }
            },
        };
        timing.mark("stt", started);
        let peak = pcm.iter().map(|sample| sample.unsigned_abs()).max().unwrap_or(0);
        log::info!("STT: audio_ms={} peak={} request_ms={}", pcm.len()/16, peak, started.elapsed().as_millis());
        let text=response.as_str().or_else(||response["text"].as_str()).unwrap_or("").trim();if text.is_empty(){log::debug!("классический STT ({stt}): пустой результат");return Ok(());}
        self.dialog.on_user_final(text);
        let command = if context.phrase == crate::wake_profiles::DEFAULT_PHRASE { text.to_owned() }
            else { crate::fastcmd::command_for_phrase(text, &context.phrase) };
        let command = command.as_str();
        if crate::fastcmd::is_stop(command){
            if crate::fastcmd::is_stop_all(command) {
                self.dialog.request_stop_all();
            }
            self.dialog.annotate("стоп", "");
            self.dialog.finish_turn("");
            self.dialog.request_stop();
            self.close();
            return Ok(());
        }
        crate::engine::emit_dialog_event_for(&context.host, "dialog.thinking", &context.profile, json!({"text": text}));
        if context.tools.store.with(|s| s.profiles.len() > 1)
            && let Some(target) = crate::fastcmd::profile_switch_target(command)
        {
            let answer = match context.tools.switch_profile(&target) {
                Ok(answer) | Err(answer) => answer,
            };
            self.dialog.on_bot(&answer);
            self.speak(context, &answer, generation, Some(timing)).await?;
            self.dialog.finish_turn("");
            return Ok(());
        }
        if let Some((owner,answer))=context.host.voice_prefix_command(command).await {
            self.dialog.annotate(&owner,&answer);
            self.speak(context,&answer,generation, Some(timing)).await?;
            self.dialog.finish_turn("");
            return Ok(());
        }
        if crate::music::is_set_current_track_as_alarm(command)
            && let Some(set_alarm) = &context.tools.set_default_alarm_music
        {
            let answer = set_alarm().await;
            self.dialog.on_bot(&answer);
            self.speak(context, &answer, generation, Some(timing)).await?;
            self.dialog.finish_turn("");
            return Ok(());
        }
        if let Some(question)=crate::fastcmd::clarification(command) {
            self.dialog.annotate("уточнение",question);self.speak(context,question,generation, Some(timing)).await?;self.dialog.finish_turn("");return Ok(());
        }
        if let Some(control)=&context.tools.music_fast {
            let answer=control(command.to_string()).await;
            if let Some(answer)=answer{self.dialog.on_bot(&answer);self.speak(context,&answer,generation, Some(timing)).await?;self.dialog.finish_turn("");return Ok(());}
        }
        let mut close_after = false;
        let outcome = context.host.command_outcome(command, None).await;
        let answer = match outcome {
            crate::plugins::CommandOutcome::Handled(answer) => answer,
            crate::plugins::CommandOutcome::Passthrough => {
                if context.profile.is_classic() && context.profile.effective_llm_engine() == "local" {
                    "Локальный режим: команда не распознана.".to_string()
                } else {
                    let history=context.history.lock().unwrap().clone();
                    let prepare = Instant::now();
                    let (extra,defs)=context.tools.prepare().await;
                    timing.mark("prepare", prepare);
                    let llm_provider = {
                        let e = context.profile.effective_llm_engine();
                        if e.is_empty() { "classic" } else { e }
                    };
                    let llm = Instant::now();
                    let reply=match crate::llm::ask_with_history_detail_pool(&context.host,&context.settings,&context.profile,&format!("{}\n{}\n{extra}",context.instructions,crate::rules::BACKEND_RULES),&history,text,&context.tools,defs,context.gemini_pool.as_deref(),Some(timing.id)).await {
                        Ok(r) => r,
                        Err(e) => { self.record_failure(context, llm_provider, crate::voice_error::Stage::Connect, &e); return Err(e); }
                    };
                    timing.mark("llm", llm);
                    if self.dialog.stop_requested() || self.dialog.close_requested() {
                        self.dialog.finish_turn("");
                        self.close();
                        return Ok(());
                    }
                    close_after = reply.close_dialog && !crate::music::wants_keep_talking(text);
                    if self.generation.load(Ordering::SeqCst)==generation{
                        let mut h=context.history.lock().unwrap();
                        h.push(crate::llm::Turn{role:"user",content:text.to_owned()});
                        h.push(crate::llm::Turn{role:"assistant",content:reply.text.clone()});
                        if h.len()>12{let drop_n=h.len()-12;h.drain(..drop_n);}
                    }
                    reply.text
                }
            }
            crate::plugins::CommandOutcome::None => {
                if let Some(on) = crate::bluetooth::parse_bt_command(command) {
                    if on {
                        crate::bluetooth::enable_pairing(None).unwrap_or_else(|e| format!("Bluetooth: {e}"))
                    } else {
                        crate::bluetooth::disable().unwrap_or_else(|e| format!("Bluetooth: {e}"))
                    }
                } else if (context.settings.native_timers || context.settings.standalone_no_alice)
                    && let Some(answer) = context.tools.timers.as_ref().and_then(|tm| {
                        let now = context.settings.now();
                        let default_dismiss = if context.settings.alarm_button_only {
                            crate::timers::DismissMode::Button
                        } else {
                            crate::timers::DismissMode::Both
                        };
                        tm.handle_voice_with(command, &now, default_dismiss)
                    })
                {
                    answer
                } else if let Some(va) = crate::speakervol::parse_volume_command(command) {
                    let answer = match va {
                        crate::speakervol::VolumeAction::Mute(m) => {
                            let _ = crate::speakervol::set_mute(m);
                            if m { "Микрофон выключен.".to_string() } else { "Микрофон включён.".to_string() }
                        }
                        crate::speakervol::VolumeAction::Set(lvl) => {
                            let _ = crate::speakervol::set_alice_volume(lvl);
                            format!("Громкость {lvl}.")
                        }
                        crate::speakervol::VolumeAction::Step(d) => {
                            let next = (crate::speakervol::speaker_volume().unwrap_or(5) + d).clamp(0, 10);
                            let _ = crate::speakervol::set_alice_volume(next);
                            format!("Громкость {next}.")
                        }
                    };
                    if self.generation.load(Ordering::SeqCst) == generation {
                        self.dialog.on_bot(&answer);
                        self.play_sound(crate::sounds::Sound::Volume, generation).await?;
                        self.dialog.finish_turn("");
                    }
                    return Ok(());
                } else if let Some(cmd) = (!context.settings.standalone_no_alice)
                    .then(|| crate::fastcmd::alice_skill_for_opts(
                        command,
                        crate::music::allow_alice_music(
                            &context.host.music_providers(),
                            context.settings.use_home("yandexmusic"),
                            command,
                        ),
                        !context.settings.native_timers,
                    ))
                    .flatten()
                {
                    tokio::task::spawn_blocking(move||crate::alice::text(&cmd,false)).await.map_err(|e|e.to_string())??;
                    self.dialog.on_bot("Передал Алисе");self.dialog.finish_turn("");return Ok(());
                } else if let Some(answer) = context.tools.ha_vacuum(command).await {
                    answer
                } else if let Some(r) = context.tools.fast_smart_home(command).await {
                    if r.ok && r.silent {
                        if self.generation.load(Ordering::SeqCst) == generation {
                            self.dialog.on_bot(&r.answer);
                            self.play_sound(crate::sounds::iot_sound_for(command), generation).await?;
                            self.dialog.finish_turn("");
                        }
                        return Ok(());
                    }
                    r.answer
                } else if context.profile.is_classic() && context.profile.effective_llm_engine() == "local" {
                    "Локальный режим: команда не распознана.".to_string()
                } else {
                    let history=context.history.lock().unwrap().clone();
                    let prepare = Instant::now();
                    let (extra,defs)=context.tools.prepare().await;
                    timing.mark("prepare", prepare);
                    let llm_provider = {
                        let e = context.profile.effective_llm_engine();
                        if e.is_empty() { "classic" } else { e }
                    };
                    let llm = Instant::now();
                    let reply=match crate::llm::ask_with_history_detail_pool(&context.host,&context.settings,&context.profile,&format!("{}\n{}\n{extra}",context.instructions,crate::rules::BACKEND_RULES),&history,text,&context.tools,defs,context.gemini_pool.as_deref(),Some(timing.id)).await {
                        Ok(r) => r,
                        Err(e) => { self.record_failure(context, llm_provider, crate::voice_error::Stage::Connect, &e); return Err(e); }
                    };
                    timing.mark("llm", llm);
                    if self.dialog.stop_requested() || self.dialog.close_requested() {
                        self.dialog.finish_turn("");
                        self.close();
                        return Ok(());
                    }
                    close_after = reply.close_dialog && !crate::music::wants_keep_talking(text);
                    if self.generation.load(Ordering::SeqCst)==generation{
                        let mut h=context.history.lock().unwrap();
                        h.push(crate::llm::Turn{role:"user",content:text.to_owned()});
                        h.push(crate::llm::Turn{role:"assistant",content:reply.text.clone()});
                        if h.len()>12{let drop_n=h.len()-12;h.drain(..drop_n);}
                    }
                    reply.text
                }
            }
        };
        if self.generation.load(Ordering::SeqCst)!=generation{return Ok(());}
        self.dialog.on_bot(&answer);
        self.speak(context,&answer,generation, Some(timing)).await?;
        self.dialog.finish_turn("");
        if close_after {
            self.dialog.request_close();
        }
        Ok(())
    }
    async fn play_sound(&self, kind: crate::sounds::Sound, generation: u64) -> Result<(), String> {
        let rate = self.rate();
        let s = crate::sounds::load(kind, rate);
        let samples: Vec<i16> = if s.rate == rate {
            if s.native {
                s.pcm.iter().map(|&v| (v as f64 * 0.16) as i16).collect()
            } else {
                s.pcm.clone()
            }
        } else {
            let n = (s.pcm.len() * rate) / s.rate.max(1);
            (0..n).map(|i| {
                let pos = i as f64 * s.rate as f64 / rate as f64;
                let idx = (pos as usize).min(s.pcm.len().saturating_sub(1));
                let next = (idx + 1).min(s.pcm.len().saturating_sub(1));
                let frac = pos - idx as f64;
                let v = s.pcm[idx] as f64 * (1.0 - frac) + s.pcm[next] as f64 * frac;
                (if s.native { v * 0.16 } else { v }) as i16
            }).collect()
        };
        for chunk in samples.chunks(1200) {
            let mut pcm = chunk.to_vec();
            loop {
                if self.generation.load(Ordering::SeqCst) != generation {
                    return Ok(());
                }
                let tx = self.out.lock().unwrap().clone().ok_or("Разговор закрыт")?;
                match tx.try_send(pcm) {
                    Ok(()) => break,
                    Err(std::sync::mpsc::TrySendError::Full(data)) => pcm = data,
                    Err(_) => return Ok(()),
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        Ok(())
    }
    async fn speak_alice(&self, context: &Context, text: &str, generation: u64, timing: Option<TurnTiming>, started: Instant) -> Result<(), String> {
        if context.settings.standalone_no_alice {
            return Err("Для озвучки включите штатную Алису".into());
        }
        if self.closed.load(Ordering::SeqCst) || self.generation.load(Ordering::SeqCst) != generation {
            return Ok(());
        }
        self.dialog.working(1);
        struct Speaking<'a> {
            cancelled: Arc<AtomicBool>,
            dialog: &'a Dialog,
        }
        impl Drop for Speaking<'_> {
            fn drop(&mut self) {
                self.cancelled.store(true, Ordering::SeqCst);
                self.dialog.working(-1);
            }
        }
        let speaking = Speaking {
            cancelled: Arc::new(AtomicBool::new(false)),
            dialog: &self.dialog,
        };
        let cancelled = speaking.cancelled.clone();
        static CITATION: std::sync::LazyLock<regex_lite::Regex> = std::sync::LazyLock::new(|| {
            regex_lite::Regex::new(r"\s*\(\[[^\]]+\]\(https?://[^\s)]+\)\)").unwrap()
        });
        let text = CITATION.replace_all(text, "").into_owned();
        let result = tokio::task::spawn_blocking(move || {
            static ALICE_SPEECH: Mutex<()> = Mutex::new(());
            let _guard = ALICE_SPEECH.lock().map_err(|e| e.to_string())?;
            crate::alice::vocalize_reply_observed(&text, Duration::from_secs(90),
                || cancelled.load(Ordering::SeqCst),
                |stage| {
                    if let Some(t) = timing { t.mark(stage, started); }
                })
        })
        .await
        .map_err(|e| e.to_string())?;
        if result.is_ok() {
            self.dialog.heard_voice();
        } else if let Err(ref err) = result {
            log::warn!("Штатная озвучка Алисы: {err}");
        }
        result
    }

    async fn speak(&self,context:&Context,text:&str,generation:u64,timing:Option<TurnTiming>)->Result<(),String>{
        let started = Instant::now();
        if let Some(t) = timing { t.mark("answer_ready", t.captured); }
        let provider=context.profile.effective_tts_engine();
        if provider == "alice" {
            return self.speak_alice(context, text, generation, timing, started).await;
        }
        if provider == "none" {
            let ok = !text.starts_with("Не ")
                && !text.starts_with("Локальный режим")
                && !text.starts_with("Ошибка");
            return self
                .play_sound(
                    if ok {
                        crate::sounds::Sound::TurnOn
                    } else {
                        crate::sounds::Sound::Error
                    },
                    generation,
                )
                .await;
        }
        let voice=if !context.profile.tts_voice.is_empty(){context.profile.tts_voice.as_str()}else if !context.profile.voice.is_empty(){context.profile.voice.as_str()}else if provider=="openai"{"alloy"}else{""};
        let result=match provider {
            "openai"=>{
                let model=if context.profile.tts_model.is_empty(){"gpt-4o-mini-tts"}else{&context.profile.tts_model};
                let body=json!({"model":model,"voice":voice,"input":text});
                match context.host.provider("openai")?.request("openai",json!({"op":"tts","key":&context.settings.openai_key,"voice":voice,"body":body}),Duration::from_secs(60)).await {
                    Ok(v) => v,
                    Err(e) => { self.record_failure(context, "openai", crate::voice_error::Stage::Connect, &e); return Err(e); }
                }
            },
            "elevenlabs"=>{
                let model=if context.profile.tts_model.is_empty(){crate::settings::ELEVEN_DEFAULT_MODEL}else{&context.profile.tts_model};
                let body=json!({"text":text,"model_id":model});
                match context.host.provider("elevenlabs")?.request("elevenlabs",json!({"op":"tts","key":&context.settings.elevenlabs_key,"voice":voice,"body":body}),Duration::from_secs(60)).await {
                    Ok(v) => v,
                    Err(e) => { self.record_failure(context, "elevenlabs", crate::voice_error::Stage::Connect, &e); return Err(e); }
                }
            },
            id=>match context.host.plugin_tts(id,json!({"text":text,"voice":voice,"model":context.profile.tts_model,"language":context.settings.language})).await {
                Ok(v) => v,
                Err(e) => { self.record_failure(context, id, crate::voice_error::Stage::Connect, &e); return Err(e); }
            },
        };
        if let Some(t) = timing { t.mark("tts_response", started); }
        let b64=result["audio"].as_str().or_else(||result["audio_b64"].as_str()).ok_or("Нет голоса TTS")?;
        let bytes=B64.decode(b64).map_err(|_|"Неверный голос TTS")?;
        let rate=result["rate"].as_u64().unwrap_or(24000) as usize;
        if !matches!(rate,16000|24000|48000) || bytes.len()%2!=0{return Err("Неверный формат TTS".into());}
        let samples:Vec<i16>=bytes.chunks_exact(2).map(|b|i16::from_le_bytes([b[0],b[1]])).collect();
        let samples=resample_pcm(&samples,rate,24000);
        for (i, chunk) in samples.chunks(1200).enumerate(){
            let mut pcm=chunk.to_vec();
            loop {
                if self.closed.load(Ordering::SeqCst) || self.generation.load(Ordering::SeqCst)!=generation{return Ok(());}
                let tx=self.out.lock().unwrap().clone().ok_or("Разговор закрыт")?;
                match tx.try_send(pcm){Ok(())=>break,Err(std::sync::mpsc::TrySendError::Full(data))=>pcm=data,Err(_)=>return Ok(())}
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            if i == 0 && let Some(t) = timing {
                t.mark("first_pcm_queued", started);
            }
        }
        Ok(())
    }
}
impl Session for Classic {
    fn handles_commands(&self)->bool{true}
    fn feed(&self,pcm:&[i16]){if !self.closed.load(Ordering::SeqCst){let _=self.frames.try_send(pcm.to_vec());}}
    fn take_audio(&self)->Option<Receiver<Vec<i16>>>{self.audio.lock().unwrap().take()}
    fn rate(&self)->usize{24000}
    fn ready(&self,_:Duration)->Result<(),String>{Ok(())}
    fn say(&self,text:&str)->Result<(),String>{self.say.try_send(text.to_string()).map_err(|e|e.to_string())}
    fn close(&self){self.closed.store(true,Ordering::SeqCst);self.stop.notify_one();}
    fn dialog(&self)->&Dialog{&self.dialog}
    fn interrupted(&self)->bool{self.interrupted.swap(false,Ordering::SeqCst)}
    fn last_failure(&self)->Option<crate::voice_error::VoiceFailure>{self.last_failure.lock().unwrap().clone()}
}
pub(crate) struct Capture {
    preroll: Vec<i16>,
    speech: Vec<i16>,
    silence: usize,
    speaking: bool,
    voiced_frames: usize,
    silence_limit: usize,
    use_peak: bool,
    boost_db: i64,
    activity: crate::engine::InputActivity,
}

impl Default for Capture {
    fn default() -> Self {
        Self::new(0.7, 24.0, 0)
    }
}

impl Capture {
    fn new(silence_s: f64, initial_background: f32, boost_db: i64) -> Self {
        let silence_limit = (silence_s.clamp(0.4, 5.0) * 16000.0).round() as usize;
        Self {
            preroll: Vec::new(),
            speech: Vec::new(),
            silence: 0,
            speaking: false,
            voiced_frames: 0,
            silence_limit,
            use_peak: true,
            boost_db,
            activity: crate::engine::InputActivity::with_background(initial_background),
        }
    }

    pub(crate) fn local(silence_s: f64, background: f32, boost_db: i64) -> Self {
        Self { use_peak: false, ..Self::new(silence_s, background, boost_db) }
    }

    pub(crate) fn in_speech(&self) -> bool { self.speaking }

    pub(crate) fn feed_chunks(&mut self, pcm: &[i16]) -> (bool, Vec<Vec<i16>>) {
        let mut started = false;
        let mut finished = Vec::new();
        for chunk in pcm.chunks(320) {
            let voiced = (chunk.len() >= 64 && self.activity.observe(chunk, true, self.boost_db))
                || (self.use_peak && crate::engine::loud(chunk));
            if !self.speaking && !voiced {
                self.preroll.extend_from_slice(chunk);
                if self.preroll.len() > 4800 {
                    let drop_n = self.preroll.len() - 4800;
                    self.preroll.drain(..drop_n);
                }
                continue;
            }
            if !self.speaking {
                self.speaking = true;
                started = true;
                self.voiced_frames = 1;
                self.silence = 0;
                self.speech = std::mem::take(&mut self.preroll);
                self.speech.extend_from_slice(chunk);
                continue;
            }
            self.speech.extend_from_slice(chunk);
            if voiced {
                self.silence = 0;
                self.voiced_frames += 1;
            } else {
                self.silence += chunk.len();
            }
            if self.silence >= self.silence_limit || self.speech.len() >= 16000 * 45 {
                self.speaking = false;
                self.silence = 0;
                let vf = std::mem::take(&mut self.voiced_frames);
                let result = std::mem::take(&mut self.speech);
                if result.len() >= 3200 && vf >= 2 {
                    finished.push(result);
                }
            }
        }
        (started, finished)
    }

    #[cfg(test)]
    fn feed(&mut self, pcm: &[i16]) -> Option<Vec<i16>> {
        self.feed_chunks(pcm).1.into_iter().next()
    }
}
fn resample_pcm(samples:&[i16],from_rate:usize,to_rate:usize)->Vec<i16>{
    if from_rate==to_rate || samples.is_empty(){return samples.to_vec();}
    let out_len=(samples.len() as u64 * to_rate as u64 / from_rate as u64) as usize;
    (0..out_len).map(|i|{
        let pos=i as u64 * from_rate as u64;
        let left=(pos / to_rate as u64) as usize;
        let frac=(pos % to_rate as u64) as f32 / to_rate as f32;
        let a=f32::from(samples[left]);
        let b=f32::from(*samples.get(left+1).unwrap_or(&samples[left]));
        (a+(b-a)*frac).round().clamp(-32768.0,32767.0) as i16
    }).collect()
}
pub(crate) fn wav(pcm:&[i16])->Vec<u8>{
    let size=(pcm.len()*2) as u32;let mut out=Vec::with_capacity(size as usize+44);out.extend(b"RIFF");out.extend((size+36).to_le_bytes());out.extend(b"WAVEfmt ");out.extend(16u32.to_le_bytes());out.extend(1u16.to_le_bytes());out.extend(1u16.to_le_bytes());out.extend(16000u32.to_le_bytes());out.extend(32000u32.to_le_bytes());out.extend(2u16.to_le_bytes());out.extend(16u16.to_le_bytes());out.extend(b"data");out.extend(size.to_le_bytes());out.extend(pcm.iter().flat_map(|p|p.to_le_bytes()));out
}
#[cfg(test)]mod tests{use super::*;#[test]fn speech_capture_is_bounded_and_wav_has_real_lengths(){let mut capture=Capture::default();for _ in 0..30{assert!(capture.feed(&[0;1600]).is_none());}assert_eq!(capture.preroll.len(),4800);assert!(capture.feed(&[2000;3200]).is_none());let data=capture.feed(&[0;11200]).unwrap();assert!(!capture.speaking);let encoded=wav(&data);assert_eq!(&encoded[..4],b"RIFF");assert_eq!(encoded.len(),44+data.len()*2);}
    #[test]fn resamples_16k_24k_and_48k_to_24k(){
        let s16:Vec<i16>=(0..1600).map(|i|(i*10) as i16).collect();
        let r16=resample_pcm(&s16,16000,24000);assert_eq!(r16.len(),2400);assert_eq!(r16[0],0);
        let s24=vec![123i16;2400];assert_eq!(resample_pcm(&s24,24000,24000),s24);
        let s48:Vec<i16>=(0..4800).map(|i|(i*5) as i16).collect();
        let r48=resample_pcm(&s48,48000,24000);assert_eq!(r48.len(),2400);assert_eq!(r48[10],100);
    }
    #[cfg(feature="lua")]
    #[tokio::test]
    async fn classic_pipeline_runs_lua_stt_llm_with_history_and_tts(){
        let dir=std::env::temp_dir().join(format!("jarvis-classic-lua-{}",crate::settings::rand_hex(6)));
        for (id,provides,src) in [
            ("my-stt","stt",r#"local n=0;return {transcribe=function(req) n=n+1;assert(req.rate==16000 and req.model=='whisper-x');return {text='вопрос '..n} end}"#),
            ("my-llm","llm",r#"return {chat=function(req) assert(req.model=='custom-m');if #req.messages==2 then return 'ответ 1' end;assert(#req.messages==4 and req.messages[2].content=='вопрос 1' and req.messages[3].content=='ответ 1');return 'ответ 2' end}"#),
            ("my-tts","tts",r#"return {speak=function(req) return {audio='AQABAA==',rate=16000} end}"#),
        ]{
            let pdir=dir.join("plugins").join(id);std::fs::create_dir_all(&pdir).unwrap();
            std::fs::write(pdir.join("plugin.json"),json!({"id":id,"name":id,"version":"1","kind":"lua","category":"assistant","main":"main.lua","provides":[provides]}).to_string()).unwrap();
            std::fs::write(pdir.join("main.lua"),src).unwrap();
        }
        let host=Host::new(dir.clone(),crate::plugins::Hooks::default());host.load().await;
        let store=crate::settings::Store::open(dir.join("settings.json")).unwrap();
        let tools=Arc::new(Tools::new(host.clone(),store));
        let journal=Arc::new(Journal::default());
        let profile=Profile{mode:"classic".into(),engine:"classic".into(),stt_engine:"my-stt".into(),stt_model:"whisper-x".into(),llm_engine:"my-llm".into(),llm_model:"custom-m".into(),tts_engine:"my-tts".into(),tts_voice:"v1".into(),..Default::default()};
        let sess=Classic::open(&tokio::runtime::Handle::current(),host.clone(),tools.clone(),journal.clone(),Settings::default(),profile.clone(),"inst".into(),"Джарвис".into());
        let rx=sess.take_audio().unwrap();
        let ctx=Context{host:host.clone(),tools,settings:Settings::default(),profile,instructions:"inst".into(),phrase:"Джарвис".into(),history:Mutex::new(Vec::new()),gemini_pool:None,proxy:None};
        sess.turn(&ctx,vec![0;3200],0, TurnTiming::new()).await.unwrap();
        let pcm1=rx.recv_timeout(Duration::from_secs(2)).unwrap();assert_eq!(pcm1.len(),3);
        sess.turn(&ctx,vec![0;3200],0, TurnTiming::new()).await.unwrap();
        let pcm2=rx.recv_timeout(Duration::from_secs(2)).unwrap();assert_eq!(pcm2.len(),3);
        let items=journal.items(10);assert!(items.iter().any(|t|t.answer=="ответ 2"));
        sess.close();host.stop_all().await;std::fs::remove_dir_all(dir).unwrap();
    }

    fn sine_wave(samples: usize, amp: i16) -> Vec<i16> {
        (0..samples)
            .map(|i| ((i as f64 * 2.0 * std::f64::consts::PI * 300.0 / 16000.0).sin() * amp as f64).round() as i16)
            .collect()
    }

    #[test]
    fn local_capture_ignores_isolated_peaks_and_finishes_a_spoken_command() {
        let mut capture = Capture::local(0.5, 35., 0);
        let mut noise = [15; 320];
        noise[20] = 900;
        for _ in 0..100 { assert!(!capture.feed_chunks(&noise).0); }
        assert!(capture.feed_chunks(&sine_wave(6400, 800)).0);
        let turns = (0..35).flat_map(|_| capture.feed_chunks(&noise).1).collect::<Vec<_>>();
        assert_eq!(turns.len(), 1);
    }

    #[test]
    fn capture_hears_quiet_speech_below_loud_threshold() {
        let wave = sine_wave(16000, 140);
        assert!(!crate::engine::loud(&wave));
        let mut capture = Capture::new(0.7, 24.0, 0);
        assert!(capture.feed(&vec![0; 4800]).is_none());
        let (_, utts) = capture.feed_chunks(&wave);
        assert!(utts.is_empty());
        assert!(capture.speaking);
        let (_, utts) = capture.feed_chunks(&vec![0; 11200]);
        assert_eq!(utts.len(), 1);
        assert!(!capture.speaking);
    }

    #[test]
    fn capture_ignores_steady_background_noise() {
        let noise = sine_wave(32000, 36);
        let mut capture = Capture::new(0.7, 40.0, 0);
        assert!(capture.feed_chunks(&noise).1.is_empty());
        assert!(!capture.speaking);
        assert!(capture.feed_chunks(&vec![0; 16000]).1.is_empty());
    }

    #[test]
    fn capture_respects_custom_stt_silence_s() {
        let wave = sine_wave(8000, 200);
        let mut capture = Capture::new(2.0, 24.0, 0);
        let (_, u1) = capture.feed_chunks(&wave);
        assert!(u1.is_empty() && capture.speaking);
        let (_, u2) = capture.feed_chunks(&vec![0; 19200]); // 1.2 с паузы < 2.0 с
        assert!(u2.is_empty() && capture.speaking);
        let (_, u3) = capture.feed_chunks(&sine_wave(6400, 200));
        assert!(u3.is_empty() && capture.speaking);
        let (_, u4) = capture.feed_chunks(&vec![0; 32000]); // 2.0 с тишины
        assert_eq!(u4.len(), 1);
        assert!(!capture.speaking);
    }

    #[test]
    fn capture_splits_monolithic_buffer_into_20ms_frames() {
        let mut buf = vec![0i16; 6400];
        buf.extend_from_slice(&sine_wave(12800, 200));
        buf.extend_from_slice(&vec![0i16; 16000]);
        buf.extend_from_slice(&vec![0i16; 12800]);
        assert_eq!(buf.len(), 48000);
        let mut capture = Capture::new(0.7, 24.0, 0);
        let (started, utts) = capture.feed_chunks(&buf);
        assert!(started);
        assert_eq!(utts.len(), 1);
        assert!(!capture.speaking);
    }

    #[cfg(feature="lua")]
    #[tokio::test]
    async fn local_llm_and_none_tts_run_without_cloud_calls() {
        let dir = std::env::temp_dir().join(format!("jarvis-classic-local-{}", crate::settings::rand_hex(6)));
        let pdir = dir.join("plugins").join("my-stt");
        std::fs::create_dir_all(&pdir).unwrap();
        std::fs::write(
            pdir.join("plugin.json"),
            json!({"id":"my-stt","name":"my-stt","version":"1","kind":"lua","category":"assistant","main":"main.lua","provides":["stt"]}).to_string(),
        ).unwrap();
        std::fs::write(
            pdir.join("main.lua"),
            r#"return {transcribe=function() return {text='неизвестная локальная фраза'} end}"#,
        ).unwrap();

        let host = Host::new(dir.clone(), crate::plugins::Hooks::default());
        host.load().await;
        let store = crate::settings::Store::open(dir.join("settings.json")).unwrap();
        let tools = Arc::new(Tools::new(host.clone(), store));
        let journal = Arc::new(Journal::default());
        let profile = Profile {
            mode: "classic".into(),
            engine: "classic".into(),
            stt_engine: "my-stt".into(),
            llm_engine: "local".into(),
            tts_engine: "none".into(),
            ..Default::default()
        };
        let sess = Classic::open(
            &tokio::runtime::Handle::current(),
            host.clone(),
            tools.clone(),
            journal.clone(),
            Settings::default(),
            profile.clone(),
            "inst".into(),
            "Джарвис".into(),
        );
        let rx = sess.take_audio().unwrap();
        let ctx = Context {
            host: host.clone(),
            tools,
            settings: Settings::default(),
            profile,
            instructions: "inst".into(),
            phrase: "Джарвис".into(),
            history: Mutex::new(Vec::new()),
            gemini_pool: None,
            proxy: None,
        };
        sess.turn(&ctx, vec![0; 3200], 0, TurnTiming::new()).await.unwrap();
        let pcm = rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(!pcm.is_empty());
        let items = journal.items(10);
        assert!(items.iter().any(|t| t.answer == "Локальный режим: команда не распознана."));
        sess.close();
        host.stop_all().await;
        let _ = std::fs::remove_dir_all(dir);
    }
}
