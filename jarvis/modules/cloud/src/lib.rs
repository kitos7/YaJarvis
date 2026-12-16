//! Optional cloud providers. Each provider is independently selected at compile time.
mod responses;
use serde_json::{Value,json};
use std::{time::Duration,net::SocketAddr,sync::Mutex};
use base64::{Engine,engine::general_purpose::STANDARD};
pub type Socket=tokio_tungstenite::WebSocketStream<reqwest::Upgraded>;
pub use tokio_tungstenite::tungstenite::Message;

pub struct Provider {
    id:&'static str,
    base:reqwest::Url,
    client:Mutex<Option<(Value,reqwest::Client)>>,
    websocket:Mutex<Option<(Value,reqwest::Client)>>,
}
impl Provider {
    pub fn new(id:&str)->Result<Self,String> {
        let (id,url):(&'static str,&str)=match id {
            #[cfg(feature="openai")] "openai"=>("openai","https://api.openai.com/"),
            #[cfg(feature="gemini")] "gemini"=>("gemini","https://generativelanguage.googleapis.com/"),
            #[cfg(feature="grok")] "grok"=>("grok","https://api.x.ai/"),
            #[cfg(feature="elevenlabs")] "elevenlabs"=>("elevenlabs","https://api.elevenlabs.io/"),
            _=>return Err("Провайдер не включён в сборку".into()),
        };
        Ok(Self{id,base:reqwest::Url::parse(url).map_err(|e|e.to_string())?,client:Mutex::default(),websocket:Mutex::default()})
    }
    pub fn id(&self)->&'static str{self.id}
    pub async fn socket(&self,key:&str,network:&Value)->Result<Socket,String>{
        self.socket_for(key,network,None).await
    }
    pub async fn socket_for(&self,key:&str,network:&Value,session:Option<&Value>)->Result<Socket,String>{
        use tokio_tungstenite::tungstenite::{handshake::{client::generate_key,derive_accept_key},protocol::{Role,WebSocketConfig}};
        if key.is_empty() || key.len()>4096 || key.bytes().any(|b|b<33 || b>126){return Err("Неверный API-ключ".into());}
        let secret=if self.id=="elevenlabs"{
            let session=session.filter(|s|s.is_object()).ok_or("Нужны настройки ElevenLabs Realtime")?;
            let value=self.request(json!({"key":key,"op":"realtime.session","body":{"session":session,"expires_after":{"seconds":600}}}),network.clone()).await?;
            Some(value["value"].as_str().filter(|s|!s.is_empty()&&s.len()<=4096&&s.bytes().all(|b|(33..=126).contains(&b))).ok_or("ElevenLabs не выдал вход для сессии")?.to_string())
        }else{None};
        let path=match self.id{
            #[cfg(feature="openai")] "openai"=>"v1/live/sessions",
            #[cfg(feature="grok")] "grok"=>"v1/realtime",
            #[cfg(feature="gemini")] "gemini"=>"ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent",
            #[cfg(feature="elevenlabs")] "elevenlabs"=>"v1/convai/realtime",
            _=>return Err("Нет голосового WebSocket у этого провайдера".into()),
        };
        let mut url=self.base.join(path).map_err(|_|"Неверный адрес провайдера")?;
        if self.id=="gemini"{url.query_pairs_mut().append_pair("key",key);}
        let via_vpn = network["socks"].as_str().is_some();
        let build_ws = |c: reqwest::Client| {
            let nonce = generate_key();
            let expected = derive_accept_key(nonce.as_bytes());
            let request = c
                .get(url.clone())
                .header("Connection", "Upgrade")
                .header("Upgrade", "websocket")
                .header("Sec-WebSocket-Version", "13")
                .header("Sec-WebSocket-Key", nonce);
            let request = if self.id == "gemini" {
                request
            } else if let Some(secret) = secret.as_deref() {
                request.bearer_auth(secret)
            } else {
                self.authenticate(request, key)
            };
            async move { (expected, request.send().await) }
        };
        let client = self.client_for(network, true)?;
        let (mut expected, first_res) = build_ws(client).await;
        let response = match first_res {
            Ok(resp) => resp,
            Err(err) => {
                let route_tag = if via_vpn { "vpn" } else { "direct" };
                eprintln!(
                    "{}: сетевой сбой WebSocket (route={route_tag}): {}",
                    self.id,
                    net_error_chain(&err, key)
                );
                if should_retry_transport(&err) {
                    self.websocket.lock().unwrap().take();
                    let fresh = build_client(network, true)?;
                    let (exp2, retry_res) = build_ws(fresh).await;
                    expected = exp2;
                    match retry_res {
                        Ok(resp) => resp,
                        Err(err2) => {
                            eprintln!(
                                "{}: повтор WebSocket не удался (route={route_tag}): {}",
                                self.id,
                                net_error_chain(&err2, key)
                            );
                            return Err(classify_net_error_with_route(
                                "Не подключиться к голосовому провайдеру",
                                &err2,
                                via_vpn,
                            ));
                        }
                    }
                } else {
                    return Err(classify_net_error_with_route(
                        "Не подключиться к голосовому провайдеру",
                        &err,
                        via_vpn,
                    ));
                }
            }
        };
        if response.status()!=101 || response.headers().get("Sec-WebSocket-Accept").and_then(|h|h.to_str().ok())!=Some(expected.as_str()) || response.headers().contains_key("Sec-WebSocket-Extensions") || response.headers().contains_key("Sec-WebSocket-Protocol"){
            let status = response.status();
            let retry_after = header_retry_after(response.headers());
            let mut response = response;
            let bytes = read_body(&mut response, 16 * 1024).await.unwrap_or_default();
            let detail = format_http_error_detail(key, retry_after, &bytes);
            if self.id == "gemini" && status.as_u16() == 404 {
                return Err(if detail.is_empty() {
                    "Gemini Live вернул HTTP 404 на адресе голосового WebSocket".into()
                } else {
                    format!("Gemini Live вернул HTTP 404 на адресе голосового WebSocket: {detail}")
                });
            }
            return Err(if detail.is_empty() {
                format!("{}: голосовой WebSocket отклонён (HTTP {})", self.id, status.as_u16())
            } else {
                format!("{}: голосовой WebSocket отклонён (HTTP {}) {detail}", self.id, status.as_u16())
            });
        }
        let upgraded=response.upgrade().await.map_err(|_|"Обрыв голосового соединения")?;
        let config=WebSocketConfig::default().max_message_size(Some(4*1024*1024)).max_frame_size(Some(4*1024*1024)).write_buffer_size(16*1024).max_write_buffer_size(256*1024);
        Ok(tokio_tungstenite::WebSocketStream::from_raw_socket(upgraded,Role::Client,Some(config)).await)
    }
    fn client_for(&self, network: &Value, websocket: bool) -> Result<reqwest::Client, String> {
        if let Some(error) = network["error"].as_str() {
            return Err(error.into());
        }
        if !network.is_object() {
            return Err("Хост не предоставил сетевой маршрут".into());
        }
        let mut saved = if websocket { &self.websocket } else { &self.client }.lock().unwrap();
        if let Some((route, client)) = saved.as_ref() {
            if route == network {
                return Ok(client.clone());
            }
        }
        let client = build_client(network, websocket)?;
        *saved = Some((network.clone(), client.clone()));
        Ok(client)
    }
    pub fn close(&self) {
        self.client.lock().unwrap().take();
        self.websocket.lock().unwrap().take();
    }
    fn authenticate(&self, request: reqwest::RequestBuilder, key: &str) -> reqwest::RequestBuilder {
        match self.id {
            "gemini" => request.header("x-goog-api-key", key),
            "elevenlabs" => request.header("xi-api-key", key),
            _ => request.bearer_auth(key),
        }
    }
    fn build_request(
        &self,
        client: &reqwest::Client,
        op: &str,
        params: &Value,
        model: &str,
        stt_audio: Option<&[u8]>,
    ) -> Result<(reqwest::RequestBuilder, bool), String> {
        let segment = segment_valid;
        let mut binary = false;
        let request = match (self.id, op) {
            #[cfg(feature = "elevenlabs")]
            ("elevenlabs", "realtime.session") => client
                .post(self.base.join("v1/convai/realtime/client_secrets").unwrap())
                .json(&params["body"]),
            (_, "settings.validate" | "models") => {
                let path = match self.id {
                    "gemini" => "v1beta/models",
                    "elevenlabs" => "v1/user/subscription",
                    _ => "v1/models",
                };
                client.get(self.base.join(path).map_err(|e| e.to_string())?)
            }
            #[cfg(feature = "openai")]
            ("openai", "text") => client
                .post(self.base.join("v1/responses").unwrap())
                .json(&params["body"]),
            #[cfg(feature = "grok")]
            ("grok", "text") => client
                .post(self.base.join("v1/chat/completions").unwrap())
                .json(&params["body"]),
            #[cfg(feature = "gemini")]
            ("gemini", "text") => {
                if !segment(model) {
                    return Err("Неверная модель Gemini".into());
                }
                client
                    .post(self.base.join(&format!("v1beta/models/{model}:generateContent")).unwrap())
                    .json(&params["body"])
            }
            #[cfg(feature = "openai")]
            ("openai", "tts") => {
                binary = true;
                let mut body = params["body"].clone();
                body["response_format"] = json!("pcm");
                client
                    .post(self.base.join("v1/audio/speech").unwrap())
                    .json(&body)
            }
            #[cfg(feature = "elevenlabs")]
            ("elevenlabs", "tts") => {
                let voice = params["voice"].as_str().unwrap_or("");
                if !segment(voice) {
                    return Err("Неверный ID голоса".into());
                }
                binary = true;
                client
                    .post(self.base.join(&format!("v1/text-to-speech/{voice}")).unwrap())
                    .query(&[("output_format", "pcm_24000")])
                    .json(&params["body"])
            }
            #[cfg(feature = "elevenlabs")]
            ("elevenlabs", "voices") => client
                .get(self.base.join("v2/voices").unwrap())
                .query(&[("page_size", "100")]),
            #[cfg(any(feature = "openai", feature = "elevenlabs"))]
            ("openai" | "elevenlabs", "stt") => {
                let data = stt_audio.ok_or("Неверный звук STT")?.to_vec();
                let path = if self.id == "openai" {
                    "v1/audio/transcriptions"
                } else {
                    "v1/speech-to-text"
                };
                let field = if self.id == "openai" { "model" } else { "model_id" };
                if !segment(model) {
                    return Err("Неверная модель STT".into());
                }
                let (file_name, mime) = match params["format"].as_str().unwrap_or("wav").to_ascii_lowercase().as_str() {
                    "ogg" => ("speech.ogg", "audio/ogg"),
                    "mp3" => ("speech.mp3", "audio/mpeg"),
                    "m4a" => ("speech.m4a", "audio/mp4"),
                    "webm" => ("speech.webm", "audio/webm"),
                    _ => ("speech.wav", "audio/wav"),
                };
                let mut form = reqwest::multipart::Form::new()
                    .text(field, model.to_string())
                    .part("file", reqwest::multipart::Part::bytes(data).file_name(file_name).mime_str(mime).unwrap());
                if let Some(language) = params["language"].as_str().filter(|s| !s.is_empty()) {
                    form = form.text(
                        match (self.id, model) {
                            ("openai", "gpt-transcribe") => "languages[]",
                            ("openai", _) => "language",
                            _ => "language_code",
                        },
                        language.to_string(),
                    );
                }
                client.post(self.base.join(path).unwrap()).multipart(form)
            }
            _ => return Err(format!("{} не поддерживает операцию {op}", self.id)),
        };
        Ok((request, binary))
    }
    pub async fn request(&self, params: Value, network: Value) -> Result<Value, String> {
        if self.id == "openai" && params["op"] == "warm" {
            // Use the same routed pool as STT and Responses. No credentials or generation.
            let client = self.client_for(&network, false)?;
            let response = client.head(self.base.join("v1/models").unwrap())
                .timeout(Duration::from_secs(3)).send().await
                .map_err(|_| "Не удалось установить соединение OpenAI")?;
            return Ok(json!({"status":response.status().as_u16()}));
        }
        let key = params["key"].as_str().unwrap_or("").trim();
        if key.is_empty() || key.len() > 4096 || key.bytes().any(|b| b < 33 || b > 126) {
            return Err("Неверный API-ключ".into());
        }
        let op = params["op"].as_str().unwrap_or("");
        if matches!(op, "text" | "tts" | "realtime.session") && !params["body"].is_object() {
            return Err("Нужен объект body".into());
        }
        if op == "realtime.session" && params["body"].to_string().len() > 128 * 1024 {
            return Err("Слишком большие настройки сессии".into());
        }
        let model = params["model"].as_str().unwrap_or("");
        if !segment_valid(model) && op == "text" { /* checked in build_request */ }
        let via_vpn = network["socks"].as_str().is_some();
        let fresh_http1 = op == "realtime.session";
        let mut active_client = if fresh_http1 {
            build_client(&network, true)?
        } else {
            self.client_for(&network, false)?
        };
        #[cfg(feature = "gemini")]
        if self.id == "gemini" && op == "settings.validate" {
            return self.validate_gemini_key(&active_client, key).await;
        }
        let stt_audio: Option<Vec<u8>> = if matches!(self.id, "openai" | "elevenlabs") && op == "stt" {
            let data = STANDARD
                .decode(params["audio"].as_str().unwrap_or(""))
                .map_err(|_| "Неверный звук STT")?;
            if data.len() > 8 * 1024 * 1024 || data.is_empty() {
                return Err("Звук STT: от 1 байта до 8 МБ".into());
            }
            Some(data)
        } else {
            None
        };
        let (request, binary) = self.build_request(&active_client, op, &params, model, stt_audio.as_deref())?;
        let started = std::time::Instant::now();
        let mut response = match self.authenticate(request, key).send().await {
            Ok(resp) => resp,
            Err(err) => {
                let route_tag = if via_vpn { "vpn" } else { "direct" };
                eprintln!(
                    "{}: сетевой сбой (op={op}, route={route_tag}): {}",
                    self.id,
                    net_error_chain(&err, key)
                );
                if should_retry_transport(&err) {
                    if !fresh_http1 {
                        self.client.lock().unwrap().take();
                    }
                    active_client = build_client(&network, true)?;
                    let (retry_req, _) =
                        self.build_request(&active_client, op, &params, model, stt_audio.as_deref())?;
                    match self.authenticate(retry_req, key).send().await {
                        Ok(resp) => resp,
                        Err(err2) => {
                            eprintln!(
                                "{}: повтор не удался (op={op}, route={route_tag}): {}",
                                self.id,
                                net_error_chain(&err2, key)
                            );
                            return Err(classify_net_error_with_route(
                                "Нет соединения с провайдером",
                                &err2,
                                via_vpn,
                            ));
                        }
                    }
                } else {
                    return Err(classify_net_error_with_route(
                        "Нет соединения с провайдером",
                        &err,
                        via_vpn,
                    ));
                }
            }
        };
        let mut status = response.status();
        let mut retry_after = header_retry_after(response.headers());
        let limit = if binary { 16 * 1024 * 1024 } else { 4 * 1024 * 1024 };
        let stream = self.id == "openai" && op == "text" && params["body"]["stream"] == true;
        if stream && status == reqwest::StatusCode::BAD_REQUEST && params["body"]["service_tier"] == "priority" {
            let bytes = read_body(&mut response, limit).await?;
            let error: Value = serde_json::from_slice(&bytes).unwrap_or_default();
            if error["error"]["param"] != "service_tier" {
                let detail = format_http_error_detail(key, retry_after, &bytes);
                return Err(format!("openai ответил 400: {detail}"));
            }
            // Only retry a rejected tier, never a partial or accepted generation.
            let mut standard = params.clone();
            standard["body"]["service_tier"] = json!("default");
            let (request, _) = self.build_request(&active_client, op, &standard, model, None)?;
            response = self.authenticate(request, key).send().await.map_err(|_| "Ошибка повторного запроса OpenAI")?;
            status = response.status();
            retry_after = header_retry_after(response.headers());
        }
        if stream && status.is_success() && response.headers().get("content-type")
            .and_then(|v| v.to_str().ok()).is_some_and(|s| s.starts_with("text/event-stream")) {
            return responses::read(&mut response, started, limit).await;
        }
        let mut bytes = read_body(&mut response, limit).await?;
        if self.id == "gemini" && op == "text" && gemini_rejected_key(status, &bytes) {
            // Match the working Live API credential transport and keep the same network route.
            let url = self.base.join(&format!("v1beta/models/{model}:generateContent")).unwrap();
            let mut response = active_client
                .post(url)
                .query(&[("key", key)])
                .json(&params["body"])
                .send()
                .await
                .map_err(|e| classify_net_error_with_route("Нет соединения с провайдером", &e, via_vpn))?;
            status = response.status();
            retry_after = header_retry_after(response.headers());
            bytes = read_body(&mut response, limit).await?;
        }
        if !status.is_success() {
            let detail = format_http_error_detail(key, retry_after, &bytes);
            return Err(format!("{} ответил {}: {detail}", self.id, status.as_u16()));
        }
        if binary {
            if bytes.len() % 2 != 0 {
                return Err("Неверный PCM от провайдера".into());
            }
            return Ok(json!({"audio": STANDARD.encode(bytes), "rate": 24000}));
        }
        let value: Value = serde_json::from_slice(&bytes).map_err(|_| "Провайдер вернул неверный JSON")?;
        if op == "settings.validate" {
            let valid = match self.id {
                "gemini" => value["models"].is_array(),
                "elevenlabs" => value["character_limit"].is_number(),
                _ => value["data"].is_array(),
            };
            if !valid {
                return Err("Провайдер не подтвердил API-ключ".into());
            }
        }
        Ok(value)
    }
}

fn build_client(network: &Value, force_http1_fresh: bool) -> Result<reqwest::Client, String> {
    if let Some(error) = network["error"].as_str() {
        return Err(error.into());
    }
    if !network.is_object() {
        return Err("Хост не предоставил сетевой маршрут".into());
    }
    let mut builder = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(60))
        .connect_timeout(Duration::from_secs(10));
    // Forcing the request version does not disable HTTP/2 negotiation over TLS.
    if force_http1_fresh {
        builder = builder.http1_only().pool_max_idle_per_host(0);
    }
    if let Some(socks) = network["socks"].as_str() {
        let addr: SocketAddr = socks.parse().map_err(|_| "Неверный SOCKS VPN")?;
        let user = network["user"].as_str().unwrap_or("");
        let pass = network["pass"].as_str().unwrap_or("");
        if !addr.ip().is_loopback() || addr.port() == 0 || user.is_empty() || pass.is_empty() {
            return Err("Неверный SOCKS VPN".into());
        }
        builder = builder.proxy(
            reqwest::Proxy::all(format!("socks5h://{socks}"))
                .map_err(|_| "Неверный SOCKS VPN")?
                .basic_auth(user, pass),
        );
    }
    builder.build().map_err(|_| "Не создать HTTP-клиент".into())
}

fn segment_valid(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 180
        && value.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
        && !matches!(value, "." | "..")
}

#[cfg(feature = "gemini")]
fn is_gemini_region_error(bytes: &[u8]) -> bool {
    let lower = String::from_utf8_lossy(bytes).to_ascii_lowercase();
    lower.contains("location is not supported")
        || lower.contains("unsupported_country_region_territory")
        || lower.contains("not available in your country")
        || lower.contains("not supported in your region")
        || lower.contains("country, region, or territory not supported")
}

#[cfg(feature = "gemini")]
fn pick_gemini_probe_model(models_response: &Value) -> String {
    let mut candidates = Vec::new();
    for item in models_response["models"].as_array().into_iter().flatten() {
        let Some(raw) = item["name"].as_str() else { continue };
        let name = raw.strip_prefix("models/").unwrap_or(raw).trim();
        if !segment_valid(name) {
            continue;
        }
        let supports_gen = item["supportedGenerationMethods"]
            .as_array()
            .is_none_or(|arr| arr.iter().any(|v| v.as_str() == Some("generateContent")));
        if !supports_gen {
            continue;
        }
        candidates.push(name);
    }
    for preferred in ["gemini-2.5-flash-lite", "gemini-2.5-flash", "gemini-2.0-flash"] {
        if candidates.contains(&preferred) {
            return preferred.to_string();
        }
    }
    for name in candidates {
        let lower = name.to_ascii_lowercase();
        if lower.starts_with("gemini-")
            && !["embedding", "tts", "image", "audio", "aqa", "robotics"]
                .iter()
                .any(|skip| lower.contains(skip))
        {
            return name.to_string();
        }
    }
    "gemini-2.5-flash".to_string()
}

#[cfg(feature = "gemini")]
impl Provider {
    async fn validate_gemini_key(&self, client: &reqwest::Client, key: &str) -> Result<Value, String> {
        let send_error = |error: reqwest::Error| classify_net_error("Нет соединения с провайдером", &error);
        let models_url = self.base.join("v1beta/models").map_err(|e| e.to_string())?;
        let mut response = self
            .authenticate(client.get(models_url.clone()).query(&[("pageSize", "50")]), key)
            .send()
            .await
            .map_err(send_error)?;
        let mut status = response.status();
        let mut retry_after = header_retry_after(response.headers());
        let mut bytes = read_body(&mut response, 4 * 1024 * 1024).await?;
        let mut use_query_key = false;
        if gemini_rejected_key(status, &bytes) {
            let mut retry_resp = client
                .get(models_url)
                .query(&[("pageSize", "50"), ("key", key)])
                .send()
                .await
                .map_err(send_error)?;
            status = retry_resp.status();
            retry_after = header_retry_after(retry_resp.headers());
            bytes = read_body(&mut retry_resp, 4 * 1024 * 1024).await?;
            use_query_key = true;
        }
        if !status.is_success() {
            if is_gemini_region_error(&bytes) {
                return Err("Gemini недоступен из этого региона (User location is not supported). Подключите рабочий узел VPN и включите его для Gemini в «Подключениях → VPN», затем добавьте ключ снова.".into());
            }
            if gemini_rejected_key(status, &bytes) {
                return Err("Gemini отклонил API-ключ: неверный или отозванный ключ".into());
            }
            let detail = format_http_error_detail(key, retry_after, &bytes);
            return Err(format!("gemini ответил {}: {detail}", status.as_u16()));
        }
        let value: Value = serde_json::from_slice(&bytes).map_err(|_| "Провайдер вернул неверный JSON")?;
        if !value["models"].is_array() {
            return Err("Провайдер не подтвердил API-ключ".into());
        }

        let probe_model = pick_gemini_probe_model(&value);
        let probe_url = self
            .base
            .join(&format!("v1beta/models/{probe_model}:generateContent"))
            .map_err(|e| e.to_string())?;
        let probe_body = json!({
            "contents": [{"parts": [{"text": "."}]}],
            "generationConfig": {"maxOutputTokens": 1}
        });
        let probe_req = if use_query_key {
            client.post(probe_url.clone()).query(&[("key", key)])
        } else {
            self.authenticate(client.post(probe_url.clone()), key)
        };
        let mut p_resp = probe_req.json(&probe_body).send().await.map_err(send_error)?;
        let mut p_status = p_resp.status();
        let mut p_retry_after = header_retry_after(p_resp.headers());
        let mut p_bytes = read_body(&mut p_resp, 4 * 1024 * 1024).await?;
        if !use_query_key && gemini_rejected_key(p_status, &p_bytes) {
            let mut p_retry = client
                .post(probe_url)
                .query(&[("key", key)])
                .json(&probe_body)
                .send()
                .await
                .map_err(send_error)?;
            p_status = p_retry.status();
            p_retry_after = header_retry_after(p_retry.headers());
            p_bytes = read_body(&mut p_retry, 4 * 1024 * 1024).await?;
        }

        if p_status.is_success() {
            return Ok(value);
        }
        if is_gemini_region_error(&p_bytes) {
            return Err("Gemini недоступен из этого региона (User location is not supported). Подключите рабочий узел VPN и включите его для Gemini в «Подключениях → VPN», затем добавьте ключ снова.".into());
        }
        if p_status == reqwest::StatusCode::UNAUTHORIZED || gemini_rejected_key(p_status, &p_bytes) {
            let detail = format_http_error_detail(key, p_retry_after, &p_bytes);
            return Err(format!("Gemini отклонил API-ключ: {detail}"));
        }
        if p_status == reqwest::StatusCode::FORBIDDEN {
            let detail = format_http_error_detail(key, p_retry_after, &p_bytes);
            return Err(format!("Gemini запретил доступ по этому ключу (403): {detail}"));
        }
        if p_status == reqwest::StatusCode::TOO_MANY_REQUESTS
            || p_status == reqwest::StatusCode::NOT_FOUND
            || p_status.is_server_error()
        {
            return Ok(value);
        }
        let detail = format_http_error_detail(key, p_retry_after, &p_bytes);
        Err(format!("Gemini отклонил проверку ключа (HTTP {}): {detail}", p_status.as_u16()))
    }
}

fn error_chain_lower(error: &reqwest::Error) -> String {
    use std::error::Error as _;
    let mut detail = error.to_string().to_ascii_lowercase();
    let mut src = error.source();
    while let Some(s) = src {
        detail.push(' ');
        detail.push_str(&s.to_string().to_ascii_lowercase());
        src = s.source();
    }
    detail
}

fn net_error_chain(error: &reqwest::Error, key: &str) -> String {
    use std::error::Error as _;
    let mut parts = vec![error.to_string()];
    let mut src = error.source();
    while let Some(s) = src {
        let text = s.to_string();
        if parts.last() != Some(&text) {
            parts.push(text);
        }
        src = s.source();
    }
    let joined = parts.join(" | ");
    let clean = if key.is_empty() {
        joined
    } else {
        joined.replace(key, "***")
    };
    clean.chars().take(240).collect()
}

fn should_retry_transport(error: &reqwest::Error) -> bool {
    if error.is_timeout() {
        return false;
    }
    let detail = error_chain_lower(error);
    error.is_connect()
        || detail.contains("tls")
        || detail.contains("handshake")
        || detail.contains("certificate")
        || detail.contains("ssl")
        || detail.contains("unexpected eof")
        || detail.contains("eof")
        || detail.contains("incomplete")
        || detail.contains("connection reset")
        || detail.contains("broken pipe")
        || detail.contains("closed before message completed")
        || detail.contains("connection closed")
        || detail.contains("channel closed")
        || detail.contains("connection aborted")
        || detail.contains("h2")
        || detail.contains("http2")
}

fn classify_net_error_with_route(prefix: &str, error: &reqwest::Error, via_vpn: bool) -> String {
    let base = classify_net_error(prefix, error);
    let route = if via_vpn { "через туннель" } else { "напрямую" };
    format!("{base} (маршрут: {route})")
}

fn classify_net_error(prefix: &str, error: &reqwest::Error) -> String {
    let detail = error_chain_lower(error);
    if error.is_timeout() {
        format!("{prefix}: провайдер не ответил вовремя")
    } else if detail.contains("socks") || detail.contains("proxy") {
        format!("{prefix}: ошибка VPN-прокси")
    } else if detail.contains("dns") || detail.contains("lookup") || detail.contains("resolve") {
        format!("{prefix}: ошибка DNS")
    } else if detail.contains("tls")
        || detail.contains("handshake")
        || detail.contains("certificate")
        || detail.contains("ssl")
    {
        format!("{prefix}: ошибка TLS-соединения")
    } else {
        prefix.to_string()
    }
}

fn header_retry_after(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    let raw = headers.get("retry-after")?.to_str().ok()?.trim();
    raw.parse::<u64>().ok().filter(|&s| s > 0)
}

fn format_http_error_detail(key: &str, retry_after: Option<u64>, bytes: &[u8]) -> String {
    let data: Value = serde_json::from_slice(bytes).unwrap_or(Value::Null);
    let mut tags = Vec::new();
    if let Some(secs) = retry_after {
        tags.push(format!("retry={secs}s"));
    }
    if let Some(details) = data.pointer("/error/details").and_then(Value::as_array) {
        for detail in details {
            if let Some(delay) = detail.get("retryDelay").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                if !tags.iter().any(|t| t.starts_with("retry=")) {
                    tags.push(format!("retry={delay}"));
                }
            }
            if let Some(reason) = detail.get("reason").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                tags.push(format!("reason={reason}"));
            }
            if let Some(violations) = detail.get("violations").and_then(Value::as_array) {
                for v in violations.iter().take(2) {
                    if let Some(qid) = v.get("quotaId").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                        tags.push(format!("quota={qid}"));
                    }
                    if let Some(limit) = v.get("quotaValue").and_then(Value::as_str).filter(|s| *s == "0") {
                        tags.push(format!("limit: {limit}"));
                    }
                }
            }
        }
    }
    if let Some(status) = data.pointer("/error/status").and_then(Value::as_str).filter(|s| !s.is_empty()) {
        if !tags.iter().any(|t| t.contains(status)) {
            tags.push(status.to_string());
        }
    }
    let message = data
        .pointer("/error/message")
        .or_else(|| data.pointer("/detail/message"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .replace(key, "***");
    let message: String = message.chars().take(220).collect();
    if tags.is_empty() {
        message
    } else if message.is_empty() {
        format!("[{}]", tags.join(", "))
    } else {
        format!("[{}] {message}", tags.join(", "))
    }
}

async fn read_body(response: &mut reqwest::Response, limit: usize) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| "Оборван ответ провайдера")? {
        if bytes.len() + chunk.len() > limit {
            return Err("Слишком большой ответ провайдера".into());
        }
        bytes.extend(chunk);
    }
    Ok(bytes)
}

fn gemini_rejected_key(status: reqwest::StatusCode, bytes: &[u8]) -> bool {
    if status == reqwest::StatusCode::UNAUTHORIZED {
        return true;
    }
    if status != reqwest::StatusCode::BAD_REQUEST {
        return false;
    }
    let Ok(body) = serde_json::from_slice::<Value>(bytes) else { return false };
    body["error"]["details"].as_array().is_some_and(|details| {
        details.iter().any(|detail| detail["reason"] == "API_KEY_INVALID")
    }) || body["error"]["message"].as_str().is_some_and(|message| {
        message.to_ascii_lowercase().contains("api key not valid")
    })
}

#[cfg(all(test, feature = "gemini"))]
mod gemini_tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn gemini_text_retries_rejected_header_using_live_key_transport() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut provider = Provider::new("gemini").unwrap();
        provider.base = format!("http://{}/", listener.local_addr().unwrap()).parse().unwrap();
        let server = tokio::spawn(async move {
            for header_auth in [true, false] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut raw = Vec::new();
                while !raw.ends_with(b"\r\n\r\n") {
                    raw.push(socket.read_u8().await.unwrap());
                    assert!(raw.len() < 8192);
                }
                let header = String::from_utf8(raw).unwrap().to_ascii_lowercase();
                assert_eq!(header.contains("x-goog-api-key: test-key"), header_auth);
                assert_eq!(header.contains("?key=test-key"), !header_auth);
                assert!(!header.contains("authorization:"));
                let length = header.lines().find_map(|line| line.strip_prefix("content-length:"))
                    .unwrap().trim().parse().unwrap();
                let mut body = vec![0; length];
                socket.read_exact(&mut body).await.unwrap();
                assert_eq!(body, br#"{"contents":[]}"#);
                let (status, body) = if header_auth {
                    ("400 Bad Request", r#"{"error":{"details":[{"reason":"API_KEY_INVALID"}]}}"#)
                } else {
                    ("200 OK", r#"{"candidates":[]}"#)
                };
                let http = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                socket.write_all(http.as_bytes()).await.unwrap();
            }
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            let result = provider.request(json!({"op":"text","key":"test-key",
                "model":"gemini-test","body":{"contents":[]}}), json!({})).await.unwrap();
            assert_eq!(result, json!({"candidates":[]}));
            server.await.unwrap();
        }).await.unwrap();
        assert!(!gemini_rejected_key(reqwest::StatusCode::BAD_REQUEST,
            br#"{"error":{"message":"Unknown name parameters"}}"#));
    }

    #[test]
    fn extracts_retry_after_and_quota_ids_without_leaking_key() {
        let body = br#"{
            "error": {
                "code": 429,
                "status": "RESOURCE_EXHAUSTED",
                "message": "Quota exceeded for key AIzaSecretKey999",
                "details": [
                    {"@type": "type.googleapis.com/google.rpc.QuotaFailure", "violations": [{"quotaId": "GenerateRequestsPerMinutePerProjectPerModel"}]},
                    {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "42s"}
                ]
            }
        }"#;
        let detail = format_http_error_detail("AIzaSecretKey999", None, body);
        assert!(detail.contains("retry=42s"));
        assert!(detail.contains("quota=GenerateRequestsPerMinutePerProjectPerModel"));
        assert!(!detail.contains("AIzaSecretKey999"));
        assert!(detail.contains("***"));
    }

    async fn read_http_request(socket: &mut tokio::net::TcpStream) -> (String, Vec<u8>) {
        let mut raw = Vec::new();
        while !raw.windows(4).any(|w| w == b"\r\n\r\n") {
            raw.push(socket.read_u8().await.unwrap());
            assert!(raw.len() < 16 * 1024);
        }
        let split = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        let head = String::from_utf8(raw[..split].to_vec()).unwrap();
        let len: usize = head
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.eq_ignore_ascii_case("content-length").then(|| v.trim().parse().ok())?
            })
            .unwrap_or(0);
        let mut body = raw[split..].to_vec();
        if body.len() < len {
            let need = len - body.len();
            let mut rest = vec![0u8; need];
            socket.read_exact(&mut rest).await.unwrap();
            body.extend_from_slice(&rest);
        }
        (head, body)
    }

    #[tokio::test]
    async fn gemini_validate_accepts_aq_key_after_models_and_generate_probe() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut provider = Provider::new("gemini").unwrap();
        provider.base = format!("http://{}/", listener.local_addr().unwrap()).parse().unwrap();
        let aq_key = "AQ.Ab8RN6Ip6wBOyP0oGNwgsd0JXExampleKey";
        let server = tokio::spawn(async move {
            let (mut s1, _) = listener.accept().await.unwrap();
            let (h1, _) = read_http_request(&mut s1).await;
            assert!(h1.starts_with("GET /v1beta/models?pageSize=50 "), "{h1}");
            assert!(h1.to_ascii_lowercase().contains(&format!("x-goog-api-key: {}", aq_key.to_ascii_lowercase())));
            let b1 = r#"{"models":[{"name":"models/gemini-2.5-flash","supportedGenerationMethods":["generateContent"]}]}"#;
            s1.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b1}", b1.len()).as_bytes()).await.unwrap();

            let (mut s2, _) = listener.accept().await.unwrap();
            let (h2, body2) = read_http_request(&mut s2).await;
            assert!(h2.starts_with("POST /v1beta/models/gemini-2.5-flash:generateContent "), "{h2}");
            assert!(h2.to_ascii_lowercase().contains(&format!("x-goog-api-key: {}", aq_key.to_ascii_lowercase())));
            assert!(!body2.is_empty());
            let b2 = r#"{"candidates":[{"content":{"parts":[{"text":"hi"}]}}]}"#;
            s2.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b2}", b2.len()).as_bytes()).await.unwrap();
        });
        let res = provider
            .request(json!({"op":"settings.validate","key":aq_key}), json!({}))
            .await
            .unwrap();
        assert!(res["models"].is_array());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn gemini_validate_rejects_region_blocked_even_when_models_succeeds() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut provider = Provider::new("gemini").unwrap();
        provider.base = format!("http://{}/", listener.local_addr().unwrap()).parse().unwrap();
        let server = tokio::spawn(async move {
            let (mut s1, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut s1).await;
            let b1 = r#"{"models":[{"name":"models/gemini-2.5-flash-lite","supportedGenerationMethods":["generateContent"]}]}"#;
            s1.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b1}", b1.len()).as_bytes()).await.unwrap();

            let (mut s2, _) = listener.accept().await.unwrap();
            let (h2, _) = read_http_request(&mut s2).await;
            assert!(h2.starts_with("POST /v1beta/models/gemini-2.5-flash-lite:generateContent "), "{h2}");
            let b2 = r#"{"error":{"code":400,"status":"FAILED_PRECONDITION","message":"User location is not supported for the API use."}}"#;
            s2.write_all(format!("HTTP/1.1 400 Bad Request\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b2}", b2.len()).as_bytes()).await.unwrap();
        });
        let err = provider
            .request(json!({"op":"settings.validate","key":"AQ.Ab8RN6Ip6wBOyP0oGNwgsd0JXExampleKey"}), json!({}))
            .await
            .unwrap_err();
        assert!(err.contains("VPN"), "{err}");
        assert!(err.contains("User location is not supported"), "{err}");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn gemini_validate_accepts_rate_limited_valid_key_on_probe() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut provider = Provider::new("gemini").unwrap();
        provider.base = format!("http://{}/", listener.local_addr().unwrap()).parse().unwrap();
        let server = tokio::spawn(async move {
            let (mut s1, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut s1).await;
            let b1 = r#"{"models":[{"name":"models/gemini-2.5-flash"}]}"#;
            s1.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b1}", b1.len()).as_bytes()).await.unwrap();

            let (mut s2, _) = listener.accept().await.unwrap();
            let _ = read_http_request(&mut s2).await;
            let b2 = r#"{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"Quota exceeded"}}"#;
            s2.write_all(format!("HTTP/1.1 429 Too Many Requests\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b2}", b2.len()).as_bytes()).await.unwrap();
        });
        let res = provider
            .request(json!({"op":"settings.validate","key":"AQ.Ab8RN6Ip6wBOyP0oGNwgsd0JXExampleKey"}), json!({}))
            .await
            .unwrap();
        assert!(res["models"].is_array());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn gemini_validate_rejects_invalid_key_before_probe() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut provider = Provider::new("gemini").unwrap();
        provider.base = format!("http://{}/", listener.local_addr().unwrap()).parse().unwrap();
        let server = tokio::spawn(async move {
            for expect_query in [false, true] {
                let (mut s, _) = listener.accept().await.unwrap();
                let (h, _) = read_http_request(&mut s).await;
                assert_eq!(h.contains("?pageSize=50&key="), expect_query, "{h}");
                let b = r#"{"error":{"code":400,"message":"API key not valid.","details":[{"reason":"API_KEY_INVALID"}]}}"#;
                s.write_all(format!("HTTP/1.1 400 Bad Request\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}", b.len()).as_bytes()).await.unwrap();
            }
        });
        let err = provider
            .request(json!({"op":"settings.validate","key":"bad-key"}), json!({}))
            .await
            .unwrap_err();
        assert!(err.contains("отклонил API-ключ"), "{err}");
        server.await.unwrap();
    }
}

#[cfg(all(test,feature="openai"))]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt,AsyncWriteExt};
    #[cfg(feature="elevenlabs")]
    #[tokio::test]
    async fn eleven_mints_session_then_uses_only_ephemeral_bearer_for_websocket(){
        use futures_util::{SinkExt,StreamExt};
        tokio::time::timeout(Duration::from_secs(5),async{
            let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();let mut provider=Provider::new("elevenlabs").unwrap();provider.base=format!("http://{}/",listener.local_addr().unwrap()).parse().unwrap();
            let config=json!({"type":"realtime","instructions":"test","tools":[],"audio":{"input":{"format":{"rate":24000}}}});
            assert!(provider.socket_for("private-api-key",&json!({"error":"VPN blocked"}),Some(&config)).await.unwrap_err().contains("VPN blocked"));
            let server=tokio::spawn(async move{
                let (mut socket,_)=listener.accept().await.unwrap();let mut bytes=vec![];while !bytes.ends_with(b"\r\n\r\n"){bytes.push(socket.read_u8().await.unwrap());assert!(bytes.len()<8192);}
                let header=String::from_utf8_lossy(&bytes).to_lowercase();assert!(header.starts_with("post /v1/convai/realtime/client_secrets "));assert!(header.contains("xi-api-key: private-api-key"));
                let length:usize=header.lines().find_map(|l|l.strip_prefix("content-length:").map(str::trim)).unwrap().parse().unwrap();let mut body=vec![0;length];socket.read_exact(&mut body).await.unwrap();let body:Value=serde_json::from_slice(&body).unwrap();assert_eq!(body["session"]["instructions"],"test");assert_eq!(body["expires_after"]["seconds"],600);
                let body=json!({"value":"one-use-secret"}).to_string();socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await.unwrap();drop(socket);
                let (socket,_)=listener.accept().await.unwrap();let mut socket=tokio_tungstenite::accept_hdr_async(socket,|request:&tokio_tungstenite::tungstenite::handshake::server::Request,response|{assert_eq!(request.uri().path(),"/v1/convai/realtime");assert_eq!(request.headers()["authorization"],"Bearer one-use-secret");assert!(!request.headers().contains_key("xi-api-key"));Ok(response)}).await.unwrap();
                socket.send(json!({"type":"session.created"}).to_string().into()).await.unwrap();let packet=socket.next().await.unwrap().unwrap();let packet:Value=serde_json::from_slice(&packet.into_data()).unwrap();assert_eq!(packet["type"],"input_audio_buffer.append");socket.send(json!({"type":"response.audio.delta","delta":"AAA="}).to_string().into()).await.unwrap();
            });
            let mut socket=provider.socket_for("private-api-key",&json!({}),Some(&config)).await.unwrap();assert_eq!(serde_json::from_slice::<Value>(&socket.next().await.unwrap().unwrap().into_data()).unwrap()["type"],"session.created");
            socket.send(json!({"type":"input_audio_buffer.append","audio":"AAA="}).to_string().into()).await.unwrap();let reply:Value=serde_json::from_slice(&socket.next().await.unwrap().unwrap().into_data()).unwrap();assert_eq!(reply["delta"],"AAA=");server.await.unwrap();
        }).await.unwrap();
    }
    #[tokio::test]
    async fn reuses_http_connection_without_reusing_request_credentials(){
        tokio::time::timeout(Duration::from_secs(5),async{
            let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();let mut provider=Provider::new("openai").unwrap();provider.base=format!("http://{}/",listener.local_addr().unwrap()).parse().unwrap();
            let server=tokio::spawn(async move{let (mut socket,_)=listener.accept().await.unwrap();for key in ["first-key","second-key"]{let mut header=Vec::new();while !header.ends_with(b"\r\n\r\n"){let b=socket.read_u8().await.unwrap();header.push(b);assert!(header.len()<8192);}assert!(String::from_utf8_lossy(&header).to_lowercase().contains(&format!("authorization: bearer {key}")));socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\n{\"data\":[]}").await.unwrap();}});
            for key in ["first-key","second-key"]{provider.request(json!({"key":key,"op":"models"}),json!({})).await.unwrap();}
            server.await.unwrap();provider.close();assert!(provider.client.lock().unwrap().is_none());
        }).await.unwrap();
    }
    #[tokio::test]
    async fn stt_forwards_ogg_filename_and_mime_when_requested(){
        use tokio::io::{AsyncReadExt,AsyncWriteExt};
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();let addr=listener.local_addr().unwrap();
        let mut provider=Provider::new("openai").unwrap();provider.base=format!("http://{addr}/").parse().unwrap();
        let server=tokio::spawn(async move {
            let (mut socket,_)=listener.accept().await.unwrap();
            let mut req=Vec::new();
            let mut buf=[0u8;4096];
            loop {
                let n=socket.read(&mut buf).await.unwrap();
                if n==0 { break; }
                req.extend_from_slice(&buf[..n]);
                if req.windows(4).any(|w|w==b"\r\n\r\n") && req.windows(6).any(|w|w==b"OGGBYT") { break; }
            }
            let text=String::from_utf8_lossy(&req);
            assert!(text.contains("filename=\"speech.ogg\""), "{text}");
            assert!(text.contains("Content-Type: audio/ogg"), "{text}");
            let resp = "{\"text\":\"привет\"}";
            let http = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp}", resp.len());
            socket.write_all(http.as_bytes()).await.unwrap();
        });
        let b64 = STANDARD.encode(b"OGGBYT");
        let res=provider.request(json!({"key":"test-key","op":"stt","model":"gpt-4o-mini-transcribe","format":"ogg","audio":b64}),json!({})).await.unwrap();
        assert_eq!(res["text"],"привет");
        server.await.unwrap();
    }
    #[tokio::test]
    async fn authenticates_and_preserves_response_and_never_bypasses_blocked_vpn(){
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();let addr=listener.local_addr().unwrap();
        let mut provider=Provider::new("openai").unwrap();provider.base=format!("http://{addr}/").parse().unwrap();
        assert!(provider.request(json!({"key":"test-key","op":"models"}),json!({"error":"VPN blocked"})).await.unwrap_err().contains("VPN blocked"));
        let server=tokio::spawn(async move {let (mut socket,_)=listener.accept().await.unwrap();let mut request=[0;8192];let n=socket.read(&mut request).await.unwrap();let text=String::from_utf8_lossy(&request[..n]).to_lowercase();assert!(text.contains("authorization: bearer test-key"));assert!(text.starts_with("get /v1/models "));socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"data\":[]}").await.unwrap();});
        assert_eq!(provider.request(json!({"key":"test-key","op":"settings.validate"}),json!({})).await.unwrap(),json!({"data":[]}));server.await.unwrap();
    }
    #[tokio::test]
    async fn websocket_upgrade_uses_provider_route_and_validates_handshake(){
        use futures_util::{SinkExt,StreamExt};
        use tokio_tungstenite::tungstenite::{Message,handshake::server::{Request,Response}};
        let listener=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();let addr=listener.local_addr().unwrap();
        let mut provider=Provider::new("openai").unwrap();provider.base=format!("http://{addr}/").parse().unwrap();
        let server=tokio::spawn(async move {
            let (socket,_)=listener.accept().await.unwrap();
            let mut ws=tokio_tungstenite::accept_hdr_async(socket,|request:&Request,response:Response|{assert_eq!(request.uri().path(),"/v1/live/sessions");assert_eq!(request.headers()["authorization"],"Bearer test-key");Ok(response)}).await.unwrap();
            assert_eq!(ws.next().await.unwrap().unwrap().into_text().unwrap(),"hello");ws.send(Message::Text("ok".into())).await.unwrap();
        });
        let mut ws=provider.socket("test-key",&json!({})).await.unwrap();ws.send(Message::Text("hello".into())).await.unwrap();assert_eq!(ws.next().await.unwrap().unwrap().into_text().unwrap(),"ok");server.await.unwrap();
    }

    #[cfg(feature = "elevenlabs")]
    #[tokio::test]
    async fn request_retries_once_on_transport_drop_and_redacts_key() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut provider = Provider::new("elevenlabs").unwrap();
            provider.base = format!("http://{}/", listener.local_addr().unwrap()).parse().unwrap();
            let server = tokio::spawn(async move {
                // First attempt: accept and immediately drop socket to simulate early TLS/EOF reset.
                let (socket1, _) = listener.accept().await.unwrap();
                drop(socket1);

                // Second attempt (retry): accept and return valid JSON.
                let (mut socket2, _) = listener.accept().await.unwrap();
                let mut raw = Vec::new();
                while !raw.windows(4).any(|w| w == b"\r\n\r\n") {
                    raw.push(socket2.read_u8().await.unwrap());
                    assert!(raw.len() < 16 * 1024);
                }
                let head = String::from_utf8_lossy(&raw).to_ascii_lowercase();
                assert!(head.starts_with("post /v1/convai/realtime/client_secrets "), "{head}");
                let len: usize = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:").map(str::trim))
                    .unwrap()
                    .parse()
                    .unwrap();
                let mut req_body = vec![0; len];
                socket2.read_exact(&mut req_body).await.unwrap();
                let body = r#"{"value":"one-use-secret"}"#;
                socket2
                    .write_all(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
            });
            let res = provider
                .request(
                    json!({"key":"xi-secret-test","op":"realtime.session","body":{"session":{}}}),
                    json!({}),
                )
                .await
                .unwrap();
            assert_eq!(res["value"], "one-use-secret");
            server.await.unwrap();

            // Verify net_error_chain redacts secret keys in URL/error chains.
            let dead = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let dead_addr = dead.local_addr().unwrap();
            drop(dead);
            let err = build_client(&json!({}), true)
                .unwrap()
                .get(format!("http://{dead_addr}/v1?key=xi-secret-test"))
                .send()
                .await
                .unwrap_err();
            let sanitized = net_error_chain(&err, "xi-secret-test");
            assert!(!sanitized.contains("xi-secret-test"), "{sanitized}");
            assert!(sanitized.contains("***"), "{sanitized}");
        })
        .await
        .unwrap();
    }
}
