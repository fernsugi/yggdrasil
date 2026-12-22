//! The WebAssembly side: reads the config and the token, sends the one
//! request of a poll, and gives the result back.

// The generated bindings need unsafe code. Nothing else in this crate does.
#[allow(unsafe_code, clippy::too_many_arguments)]
mod bindings {
    wit_bindgen::generate!({
        path: "../../crates/ygg-connect/wit",
        world: "connector",
        pub_export_macro: true,
    });
}

use crate::pulls::{self, Config, Item};
use bindings::Guest;
use bindings::yggdrasil::connector::host;
use bindings::yggdrasil::connector::types::{
    Batch, Event, EventKind, HttpRequest, Link, WebhookReply, WebhookRequest,
};

struct Connector;

impl Guest for Connector {
    fn poll_events(cursor: Option<String>) -> Result<Batch, String> {
        let config = Config::parse(&host::get_config())?;
        let mut state = pulls::Cursor::parse(cursor.as_deref(), &config)?;
        let response = host::http_fetch(&HttpRequest {
            method: "GET".into(),
            url: pulls::url(&config, &state),
            headers: pulls::headers(&host::get_secret("GITHUB_TOKEN")?),
            body: None,
        })?;
        if response.status != 200 {
            return Err(format!("GitHub answered with status {}", response.status));
        }
        let page = pulls::page(&config, &mut state, &response.body)?;
        Ok(Batch {
            events: page.items.into_iter().map(event).collect(),
            cursor: Some(state.text()),
            more: page.more,
        })
    }

    fn webhook(_request: WebhookRequest) -> Result<WebhookReply, String> {
        Err("this connector has no webhook".into())
    }
}

fn event(item: Item) -> Event {
    Event {
        kind: EventKind::Code,
        id: item.id,
        time: item.time,
        people: item.people,
        lang: None,
        team: item.team,
        title: Some(item.title),
        content: item.content,
        links: vec![Link {
            kind: "github".into(),
            target: item.url,
        }],
    }
}

#[allow(unsafe_code)]
mod export {
    use super::{Connector, bindings};
    bindings::export!(Connector with_types_in bindings);
}
