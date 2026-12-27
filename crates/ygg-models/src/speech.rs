//! Speech to text with an OpenAI-compatible server:
//! `POST {base_url}/audio/transcriptions`. Such a server runs a Whisper model
//! inside the organization, for example vLLM, whisper.cpp or LocalAI.

use crate::chat::{Secret, http_client, post_json, server_error};
use crate::config::OpenAiSpeechConfig;
use async_trait::async_trait;
use serde_json::Value;
use ygg_core::ids::sha256_hex;
use ygg_core::ports::{Recording, Transcriber, Transcript};
use ygg_core::{Error, Result};

/// A speech-to-text client.
#[derive(Debug)]
pub struct OpenAiSpeech {
    config: OpenAiSpeechConfig,
    key: Option<Secret>,
    http: reqwest::Client,
}

impl OpenAiSpeech {
    /// Make a client. `key` is sent as a bearer token when set.
    pub fn new(config: OpenAiSpeechConfig, key: Option<Secret>) -> Result<Self> {
        config.check()?;
        let http = http_client(config.timeout_secs, config.self_hosted)?;
        Ok(Self { config, key, http })
    }

    /// The form that carries the recording, and its content type.
    fn form(&self, recording: &Recording, media_type: &str) -> (String, Vec<u8>) {
        // A line that is not in the recording: it depends on all of its bytes.
        let line = format!("ygg-{}", sha256_hex(&recording.bytes));
        let mut body = Vec::with_capacity(recording.bytes.len() + 2048);
        let fields = [
            ("model", Some(self.config.model.as_str())),
            ("response_format", Some("json")),
            ("language", self.config.language.as_deref()),
            ("prompt", self.config.prompt.as_deref()),
        ];
        for (name, value) in fields {
            let Some(value) = value else { continue };
            let part = format!(
                "--{line}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{value}\r\n"
            );
            body.extend_from_slice(part.as_bytes());
        }
        // The real name can say what the meeting was about.
        let head = format!(
            "--{line}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"recording.{}\"\r\nContent-Type: {media_type}\r\n\r\n",
            recording.format
        );
        body.extend_from_slice(head.as_bytes());
        body.extend_from_slice(&recording.bytes);
        body.extend_from_slice(format!("\r\n--{line}--\r\n").as_bytes());
        (format!("multipart/form-data; boundary={line}"), body)
    }
}

#[async_trait]
impl Transcriber for OpenAiSpeech {
    fn id(&self) -> String {
        format!("openai-compatible/{}", self.config.model)
    }

    async fn transcribe(&self, recording: Recording) -> Result<Transcript> {
        let Some(media_type) = Recording::media_type(&recording.format) else {
            return Err(Error::invalid(format!(
                "{:?} is not a known format of a recording",
                recording.format
            )));
        };
        let url = format!(
            "{}/audio/transcriptions",
            self.config.base_url.trim_end_matches('/')
        );
        let (content_type, body) = self.form(&recording, media_type);
        drop(recording);
        let mut request = self
            .http
            .post(&url)
            .header(reqwest::header::CONTENT_TYPE, content_type)
            .body(body);
        if let Some(key) = &self.key {
            request = request.bearer_auth(key.expose());
        }
        let answer = post_json(&self.id(), &[], || {
            // The tries share one copy of the recording.
            request.try_clone().expect("the body is in memory")
        })
        .await?;
        if !answer["error"].is_null() {
            // Some servers refuse a file with the status 200.
            let why = server_error(answer.to_string().as_bytes(), &[]);
            return Err(Error::invalid(format!("{}: {why}", self.id())));
        }
        let Some(text) = answer["text"].as_str() else {
            return Err(Error::external(format!(
                "{}: the answer of the server has no text",
                self.id()
            )));
        };
        Ok(Transcript {
            text: without_breaks(text),
            lang: self
                .config
                .language
                .clone()
                .or_else(|| language_code(&answer["language"])),
        })
    }
}

/// The text of an answer. whisper.cpp starts a new line after 60 characters,
/// also in the middle of a sentence or a word. Each of its lines keeps the space
/// before its first word, so the lines without the breaks are the text. An
/// answer that does not start with a space stays as it is.
fn without_breaks(text: &str) -> String {
    if text.starts_with(' ') {
        text.lines().collect::<String>().trim().to_string()
    } else {
        text.trim().to_string()
    }
}

/// The language in an answer, when it is a code. Some servers send the
/// English name of the language.
fn language_code(value: &Value) -> Option<String> {
    let code = value.as_str()?.trim().to_ascii_lowercase();
    let is_code = (2..=3).contains(&code.len()) && code.bytes().all(|b| b.is_ascii_lowercase());
    is_code.then_some(code)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_line_break_inside_of_a_sentence_goes_away() {
        // Shaped like the answers of a real whisper.cpp server.
        let german = " Wir haben entschieden, dass die Protokolle nur noch vierzeh\nn Tage bleiben.\n Dreißig Tage waren zu teuer.\n";
        assert_eq!(
            without_breaks(german),
            "Wir haben entschieden, dass die Protokolle nur noch vierzehn Tage bleiben. Dreißig Tage waren zu teuer."
        );
        let english = " We decided to use a 10 second timeout for the payments\n client.\n The change starts on Monday.\n";
        assert_eq!(
            without_breaks(english),
            "We decided to use a 10 second timeout for the payments client. The change starts on Monday."
        );
        // Other servers, and languages without spaces between words.
        for same in [
            "First line.\nSecond line.",
            "保存期間を\n14日にします。",
            "",
            "x",
        ] {
            assert_eq!(without_breaks(same), same);
        }
        assert_eq!(without_breaks(" \n \n"), "");
        assert_eq!(without_breaks("\nOne.\nTwo.\n"), "One.\nTwo.");
    }

    #[test]
    fn only_a_code_is_a_language() {
        assert_eq!(language_code(&json!("de")).as_deref(), Some("de"));
        assert_eq!(language_code(&json!(" YUE ")).as_deref(), Some("yue"));
        for other in [
            json!("german"),
            json!(""),
            json!("d1"),
            json!(null),
            json!(3),
        ] {
            assert_eq!(language_code(&other), None, "{other}");
        }
    }
}
