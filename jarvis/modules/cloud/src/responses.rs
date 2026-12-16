//! OpenAI Responses SSE. Only a completed response may trigger tool execution.
use serde_json::Value;
use std::time::Instant;

#[derive(Default)]
struct Stream {
    pending: Vec<u8>,
    first_text_ms: Option<u64>,
    completed: Option<Value>,
}

impl Stream {
    fn push(&mut self, bytes: &[u8], started: Instant) -> Result<(), String> {
        self.pending.extend_from_slice(bytes);
        let mut offset = 0;
        for line in self.pending.split_inclusive(|b| *b == b'\n') {
            if !line.ends_with(b"\n") {
                break;
            }
            offset += line.len();
            let Some(data) = line.strip_prefix(b"data:") else {
                continue;
            };
            let data = data.trim_ascii();
            if data == b"[DONE]" || data.is_empty() {
                continue;
            }
            let mut event: Value = serde_json::from_slice(data)
                .map_err(|_| "Неверное событие потока OpenAI")?;
            match event["type"].as_str() {
                Some("response.output_text.delta")
                    if self.first_text_ms.is_none()
                        && event["delta"].as_str().is_some_and(|s| !s.is_empty()) =>
                {
                    self.first_text_ms = Some(started.elapsed().as_millis() as u64);
                }
                Some("response.completed") if event["response"]["output"].is_array() => {
                    self.completed = Some(event["response"].take());
                }
                Some("error" | "response.failed" | "response.incomplete") => {
                    return Err("OpenAI не завершил поток ответа".into());
                }
                _ => {}
            }
        }
        self.pending.drain(..offset);
        Ok(())
    }

    fn finish(mut self, started: Instant) -> Result<Value, String> {
        self.push(b"\n", started)?;
        let mut value = self.completed.ok_or("Обрыв потока ответа OpenAI")?;
        value["_jarvis_first_text_ms"] = self.first_text_ms.into();
        Ok(value)
    }
}

pub(super) async fn read(
    response: &mut reqwest::Response,
    started: Instant,
    limit: usize,
) -> Result<Value, String> {
    let mut stream = Stream::default();
    let mut total = 0;
    while let Some(chunk) = response.chunk().await.map_err(|_| "Обрыв потока OpenAI")? {
        total += chunk.len();
        if total > limit {
            return Err("Слишком большой ответ OpenAI".into());
        }
        stream.push(&chunk, started)?;
    }
    stream.finish(started)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_utf8_and_crlf_preserve_completed_output() {
        let start = Instant::now();
        let data = concat!(
            "event: response.output_text.delta\r\n",
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"да\"}\r\n\r\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"output\":[{\"type\":\"message\"}],\"service_tier\":\"priority\"}}\n\n",
            "data: [DONE]"
        );
        let mut stream = Stream::default();
        for byte in data.as_bytes() {
            stream.push(&[*byte], start).unwrap();
        }
        let result = stream.finish(start).unwrap();
        assert_eq!(result["service_tier"], "priority");
        assert_eq!(result["output"][0]["type"], "message");
        assert!(result["_jarvis_first_text_ms"].is_number());
    }

    #[test]
    fn tools_have_no_text_latency_and_truncated_streams_fail() {
        let start = Instant::now();
        let mut stream = Stream::default();
        stream.push(br#"data: {"type":"response.completed","response":{"output":[{"type":"function_call"}]}}"#,start).unwrap();
        let value = stream.finish(start).unwrap();
        assert_eq!(value["output"][0]["type"], "function_call");
        assert!(value["_jarvis_first_text_ms"].is_null());
        assert!(Stream::default().finish(start).is_err());
        assert!(Stream::default().push(b"data: {\"type\":\"response.failed\"}\n",start).is_err());
    }
}

#[cfg(all(test, feature = "openai"))]
#[tokio::test]
async fn warm_and_tier_fallback_share_one_connection() {
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use std::time::Duration;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut provider = super::Provider::new("openai").unwrap();
    provider.base = format!("http://{}/", listener.local_addr().unwrap()).parse().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        for tier in ["warm", "priority", "default"] {
            let mut headers = Vec::new();
            while !headers.ends_with(b"\r\n\r\n") {
                headers.push(socket.read_u8().await.unwrap());
                assert!(headers.len() < 8192);
            }
            let headers = String::from_utf8(headers).unwrap().to_lowercase();
            if tier == "warm" {
                assert!(headers.starts_with("head /v1/models "));
                assert!(!headers.contains("authorization:"));
                socket.write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n").await.unwrap();
                continue;
            }
            assert!(headers.starts_with("post /v1/responses "));
            let length = headers.lines().find_map(|s| s.strip_prefix("content-length: ")).unwrap();
            let mut body = vec![0; length.parse().unwrap()];
            socket.read_exact(&mut body).await.unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["service_tier"], tier);
            assert_eq!(body["stream"], true);
            let (status, mime, data) = if tier == "priority" {
                ("400 Bad Request", "application/json", r#"{"error":{"param":"service_tier"}}"#)
            } else {
                ("200 OK", "text/event-stream", concat!(
                    "data: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\n\n",
                    "data: {\"type\":\"response.completed\",\"response\":{\"output\":[],\"service_tier\":\"default\"}}\n\n"
                ))
            };
            let reply = format!("HTTP/1.1 {status}\r\nContent-Type: {mime}\r\nContent-Length: {}\r\n\r\n{data}", data.len());
            socket.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        let warm = json!({"op":"warm"});
        assert!(provider.request(warm.clone(), json!({"error":"blocked"})).await.is_err());
        provider.request(warm, json!({})).await.unwrap();
        let request = json!({"op":"text","key":"test","model":"gpt-6-luna",
            "body":{"stream":true,"service_tier":"priority"}});
        let result = provider.request(request, json!({})).await.unwrap();
        assert_eq!(result["service_tier"], "default");
        assert!(result["_jarvis_first_text_ms"].is_number());
        server.await.unwrap();
    }).await.unwrap();
}
