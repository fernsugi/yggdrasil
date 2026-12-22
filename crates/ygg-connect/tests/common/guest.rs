//! Tiny connector components, made inside the tests with no outside
//! toolchain: WebAssembly text for the core module, then wit-component
//! embeds the world and encodes the component.
//!
//! The guests return static data that the builder lays out in the
//! canonical ABI, and use a bump allocator for `cabi_realloc`.

#![allow(dead_code)]

use std::fmt::Write as _;
use std::path::Path;
use wit_component::{ComponentEncoder, StringEncoding, embed_component_metadata};
use wit_parser::Resolve;

/// One event as a guest returns it.
#[derive(Clone, Debug)]
pub struct GEvent {
    /// Index of the kind: meeting 0, chat 1, code 2, doc 3, ticket 4,
    /// voice 5, email 6, note 7.
    pub kind: u8,
    pub id: String,
    pub time: String,
    pub people: Vec<String>,
    pub lang: Option<String>,
    pub team: Option<String>,
    pub title: Option<String>,
    pub content: String,
    pub links: Vec<(String, String)>,
}

impl GEvent {
    /// A chat event with an id and content.
    pub fn chat(id: &str, content: &str) -> Self {
        Self {
            kind: 1,
            id: id.into(),
            time: "2026-12-05T10:00:00Z".into(),
            people: vec![],
            lang: None,
            team: None,
            title: None,
            content: content.into(),
            links: vec![],
        }
    }
}

/// A batch as a guest returns it.
#[derive(Clone, Debug, Default)]
pub struct GBatch {
    pub events: Vec<GEvent>,
    pub cursor: Option<String>,
    pub more: bool,
}

/// A webhook reply as a guest returns it.
#[derive(Clone, Debug)]
pub struct GReply {
    pub status: u16,
    pub content_type: Option<String>,
    /// Put the request body into the reply body (a challenge echo). Without
    /// it, a call that has a body is a trap.
    pub echo: bool,
    pub events: Vec<GEvent>,
}

/// What a test guest does.
#[derive(Clone, Debug)]
pub enum Guest {
    /// `poll` returns the result whose cursor key matches the given cursor
    /// (`None` matches no cursor), else `default`. `webhook` returns
    /// `reply`, or an error when it is `None`.
    Script {
        entries: Vec<(Option<String>, Result<GBatch, String>)>,
        default: Result<GBatch, String>,
        reply: Option<GReply>,
    },
    /// `poll` loops for ever.
    Spin,
    /// `poll` grows its memory without end.
    Grow,
    /// `poll` traps.
    Trap,
    /// `poll` calls `http-fetch` `repeat` times and returns one chat event
    /// with title `status NNN` and the body as content, or the error.
    Fetch {
        method: String,
        url: String,
        headers: Vec<(String, String)>,
        body: Option<Vec<u8>>,
        repeat: u32,
    },
    /// `poll` reads a secret and returns it as content, or the error.
    Secret(String),
    /// `poll` reads a secret and returns it as the id of an event.
    SecretId(String),
    /// `poll` reads a secret and returns it as the time of an event.
    SecretTime(String),
    /// `poll` returns the config text as content.
    Config,
    /// `poll` writes `lines` log lines and returns an empty batch.
    Log { lines: u32, message: String },
    /// `poll` asks WASI for the environment, the arguments, the preopened
    /// folders, a TCP socket, a UDP socket and a name lookup, and fails when
    /// it gets any of them.
    WasiProbe,
    /// Needs `wasi:http`, which the host does not link.
    WasiHttp,
    /// `poll` prints to stdout (at most 4096 bytes) and returns an empty batch.
    Print(String),
    /// `poll` reads a secret, writes it to the log and returns it as an error.
    Leak(String),
    /// `poll` reads a secret and prints it to stdout.
    PrintSecret(String),
    /// `poll` returns many events that all point at the same bytes, so the
    /// answer is much larger than the memory of the guest.
    Alias { events: usize, bytes: usize },
    /// `poll` is this WebAssembly text. It can call the host functions
    /// (`$fetch`, `$secret`, `$config`, `$log`, [`RAW_IMPORTS`]) and itself
    /// (`$poll`), and reset the bump allocator (`$heap`).
    Raw(&'static str),
}

impl Guest {
    /// A guest that always returns one batch.
    pub fn fixed(batch: GBatch) -> Self {
        Guest::Script {
            entries: vec![],
            default: Ok(batch),
            reply: None,
        }
    }
}

const BASE: u32 = 1024;

/// What a guest that prints imports from WASI.
const STDOUT_IMPORTS: &str = r#"
  (import "wasi:cli/stdout@0.2.0" "get-stdout" (func $stdout (result i32)))
  (import "wasi:io/streams@0.2.0" "[method]output-stream.blocking-write-and-flush" (func $write (param i32 i32 i32 i32)))"#;

/// What a [`Guest::Raw`] can import from WASI.
const RAW_IMPORTS: &str = r#"
  (import "wasi:random/random@0.2.0" "get-random-bytes" (func $random (param i64 i32)))
  (import "wasi:clocks/monotonic-clock@0.2.0" "subscribe-duration" (func $timer (param i64) (result i32)))"#;

/// The static memory image of a guest.
struct Img {
    data: Vec<u8>,
}

impl Img {
    fn new() -> Self {
        Self { data: Vec::new() }
    }
    fn end(&self) -> u32 {
        BASE + self.data.len() as u32
    }
    fn alloc(&mut self, size: u32, align: u32) -> u32 {
        while !self.end().is_multiple_of(align) {
            self.data.push(0);
        }
        let at = self.end();
        self.data.resize(self.data.len() + size as usize, 0);
        at
    }
    fn w8(&mut self, at: u32, v: u8) {
        self.data[(at - BASE) as usize] = v;
    }
    fn w16(&mut self, at: u32, v: u16) {
        let i = (at - BASE) as usize;
        self.data[i..i + 2].copy_from_slice(&v.to_le_bytes());
    }
    fn w32(&mut self, at: u32, v: u32) {
        let i = (at - BASE) as usize;
        self.data[i..i + 4].copy_from_slice(&v.to_le_bytes());
    }
    fn bytes(&mut self, b: &[u8]) -> (u32, u32) {
        let at = self.alloc(b.len().max(1) as u32, 1);
        let i = (at - BASE) as usize;
        self.data[i..i + b.len()].copy_from_slice(b);
        (at, b.len() as u32)
    }
    fn string_at(&mut self, at: u32, s: &str) {
        let (p, l) = self.bytes(s.as_bytes());
        self.w32(at, p);
        self.w32(at + 4, l);
    }
    fn opt_string_at(&mut self, at: u32, s: &Option<String>) {
        if let Some(s) = s {
            self.w8(at, 1);
            self.string_at(at + 4, s);
        }
    }
    /// Event record: size 80, align 4.
    fn event_at(&mut self, at: u32, e: &GEvent) {
        self.w8(at, e.kind);
        self.string_at(at + 4, &e.id);
        self.string_at(at + 12, &e.time);
        let people = self.alloc((e.people.len() * 8).max(1) as u32, 4);
        for (i, p) in e.people.iter().enumerate() {
            self.string_at(people + 8 * i as u32, p);
        }
        self.w32(at + 20, people);
        self.w32(at + 24, e.people.len() as u32);
        self.opt_string_at(at + 28, &e.lang);
        self.opt_string_at(at + 40, &e.team);
        self.opt_string_at(at + 52, &e.title);
        self.string_at(at + 64, &e.content);
        let links = self.alloc((e.links.len() * 16).max(1) as u32, 4);
        for (i, (k, t)) in e.links.iter().enumerate() {
            self.string_at(links + 16 * i as u32, k);
            self.string_at(links + 16 * i as u32 + 8, t);
        }
        self.w32(at + 72, links);
        self.w32(at + 76, e.links.len() as u32);
    }
    /// A list of events. Gives the list address and each event address.
    fn events(&mut self, events: &[GEvent]) -> (u32, Vec<u32>) {
        let list = self.alloc((events.len() * 80).max(1) as u32, 4);
        let mut addrs = Vec::new();
        for (i, e) in events.iter().enumerate() {
            let at = list + 80 * i as u32;
            self.event_at(at, e);
            addrs.push(at);
        }
        (list, addrs)
    }
    /// `result<batch, string>`: size 28, align 4.
    fn batch_result(&mut self, r: &Result<GBatch, String>) -> (u32, Vec<u32>) {
        let at = self.alloc(28, 4);
        match r {
            Ok(b) => {
                let (list, addrs) = self.events(&b.events);
                self.w32(at + 4, list);
                self.w32(at + 8, b.events.len() as u32);
                self.opt_string_at(at + 12, &b.cursor);
                self.w8(at + 24, b.more as u8);
                (at, addrs)
            }
            Err(msg) => {
                self.w8(at, 1);
                self.string_at(at + 4, msg);
                (at, vec![])
            }
        }
    }
    /// `result<webhook-reply, string>`: size 40, align 4.
    fn reply_result(&mut self, r: &Option<GReply>) -> u32 {
        let at = self.alloc(40, 4);
        match r {
            Some(reply) => {
                let p = at + 4;
                self.w16(p, reply.status);
                self.opt_string_at(p + 4, &reply.content_type);
                let (list, _) = self.events(&reply.events);
                self.w32(p + 28, list);
                self.w32(p + 32, reply.events.len() as u32);
            }
            None => {
                self.w8(at, 1);
                self.string_at(at + 4, "this connector does not serve webhooks");
            }
        }
        at
    }
}

const HOST: &str = "yggdrasil:connector/host@0.1.0";

fn hex_data(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 3);
    for b in bytes {
        let _ = write!(s, "\\{b:02x}");
    }
    s
}

/// The WebAssembly text of a guest.
fn wat(guest: &Guest) -> String {
    let mut img = Img::new();
    let mut extra_imports = String::new();
    // Space that host calls write their results into.
    let ret = img.alloc(64, 8);
    let err = img.alloc(28, 4);
    img.w8(err, 1);

    let mut webhook = None;
    let poll_body = match guest {
        Guest::Script {
            entries,
            default,
            reply,
        } => {
            webhook = Some((img.reply_result(reply), reply.as_ref().is_some_and(|r| r.echo)));
            let mut code = String::new();
            for (key, result) in entries {
                let (addr, _) = img.batch_result(result);
                match key {
                    None => {
                        let _ = writeln!(
                            code,
                            "(if (i32.eqz (local.get $disc)) (then (return (i32.const {addr}))))"
                        );
                    }
                    Some(k) => {
                        let (p, l) = img.bytes(k.as_bytes());
                        let _ = writeln!(
                            code,
                            "(if (i32.and (local.get $disc) (call $eq (local.get $ptr) (local.get $len) (i32.const {p}) (i32.const {l}))) (then (return (i32.const {addr}))))"
                        );
                    }
                }
            }
            let (addr, _) = img.batch_result(default);
            let _ = write!(code, "(i32.const {addr})");
            code
        }
        Guest::Spin => "(loop $l (br $l)) unreachable".into(),
        Guest::Grow => "(loop $l (if (i32.eq (memory.grow (i32.const 16)) (i32.const -1)) (then unreachable)) (br $l)) unreachable".into(),
        Guest::Trap => "unreachable".into(),
        Guest::Raw(body) => {
            extra_imports = RAW_IMPORTS.into();
            (*body).into()
        }
        Guest::Fetch {
            method,
            url,
            headers,
            body,
            repeat,
        } => {
            let (mp, ml) = img.bytes(method.as_bytes());
            let (up, ul) = img.bytes(url.as_bytes());
            let hlist = img.alloc((headers.len() * 16).max(1) as u32, 4);
            for (i, (k, v)) in headers.iter().enumerate() {
                img.string_at(hlist + 16 * i as u32, k);
                img.string_at(hlist + 16 * i as u32 + 8, v);
            }
            let (bd, bp, bl) = match body {
                Some(b) => {
                    let (p, l) = img.bytes(b);
                    (1, p, l)
                }
                None => (0, 0, 0),
            };
            let mut ev = GEvent::chat("fetched", "x");
            ev.title = Some("status 000".into());
            let (ok, addrs) = img.batch_result(&Ok(GBatch {
                events: vec![ev],
                ..Default::default()
            }));
            let e = addrs[0];
            let hl = headers.len();
            format!(
                r#"(local $n i32) (local $s i32) (local $t i32)
                (block $done (loop $l
                  (call $fetch (i32.const {mp}) (i32.const {ml}) (i32.const {up}) (i32.const {ul}) (i32.const {hlist}) (i32.const {hl}) (i32.const {bd}) (i32.const {bp}) (i32.const {bl}) (i32.const {ret}))
                  (if (i32.load8_u (i32.const {ret})) (then
                    (i32.store (i32.const {err4}) (i32.load (i32.const {ret4})))
                    (i32.store (i32.const {err8}) (i32.load (i32.const {ret8})))
                    (return (i32.const {err}))))
                  (local.set $n (i32.add (local.get $n) (i32.const 1)))
                  (br_if $l (i32.lt_u (local.get $n) (i32.const {repeat})))))
                (local.set $s (i32.load16_u (i32.const {ret4})))
                (local.set $t (i32.load (i32.const {title_ptr})))
                (i32.store8 (i32.add (local.get $t) (i32.const 7)) (i32.add (i32.const 48) (i32.div_u (local.get $s) (i32.const 100))))
                (i32.store8 (i32.add (local.get $t) (i32.const 8)) (i32.add (i32.const 48) (i32.rem_u (i32.div_u (local.get $s) (i32.const 10)) (i32.const 10))))
                (i32.store8 (i32.add (local.get $t) (i32.const 9)) (i32.add (i32.const 48) (i32.rem_u (local.get $s) (i32.const 10))))
                (i32.store (i32.const {cp}) (i32.load (i32.const {ret16})))
                (i32.store (i32.const {cl}) (i32.load (i32.const {ret20})))
                (i32.const {ok})"#,
                err4 = err + 4,
                err8 = err + 8,
                ret4 = ret + 4,
                ret8 = ret + 8,
                ret16 = ret + 16,
                ret20 = ret + 20,
                title_ptr = e + 56,
                cp = e + 64,
                cl = e + 68,
            )
        }
        Guest::Secret(name) | Guest::SecretId(name) | Guest::SecretTime(name) => {
            // Where the field is in the event record.
            let field = match guest {
                Guest::SecretId(_) => 4,
                Guest::SecretTime(_) => 12,
                _ => 64,
            };
            let (np, nl) = img.bytes(name.as_bytes());
            let (ok, addrs) = img.batch_result(&Ok(GBatch {
                events: vec![GEvent::chat("secret", "x")],
                ..Default::default()
            }));
            let e = addrs[0];
            format!(
                r#"(call $secret (i32.const {np}) (i32.const {nl}) (i32.const {ret}))
                (if (i32.load8_u (i32.const {ret})) (then
                    (i32.store (i32.const {err4}) (i32.load (i32.const {ret4})))
                    (i32.store (i32.const {err8}) (i32.load (i32.const {ret8})))
                    (return (i32.const {err}))))
                (i32.store (i32.const {cp}) (i32.load (i32.const {ret4})))
                (i32.store (i32.const {cl}) (i32.load (i32.const {ret8})))
                (i32.const {ok})"#,
                err4 = err + 4,
                err8 = err + 8,
                ret4 = ret + 4,
                ret8 = ret + 8,
                cp = e + field,
                cl = e + field + 4,
            )
        }
        Guest::Config => {
            let (ok, addrs) = img.batch_result(&Ok(GBatch {
                events: vec![GEvent::chat("config", "x")],
                ..Default::default()
            }));
            let e = addrs[0];
            format!(
                r#"(call $config (i32.const {ret}))
                (i32.store (i32.const {cp}) (i32.load (i32.const {ret})))
                (i32.store (i32.const {cl}) (i32.load (i32.const {ret4})))
                (i32.const {ok})"#,
                ret4 = ret + 4,
                cp = e + 64,
                cl = e + 68,
            )
        }
        Guest::Log { lines, message } => {
            let (mp, ml) = img.bytes(message.as_bytes());
            let (ok, _) = img.batch_result(&Ok(GBatch::default()));
            format!(
                r#"(local $n i32)
                (block $done (loop $l
                  (br_if $done (i32.ge_u (local.get $n) (i32.const {lines})))
                  (call $log (i32.const 1) (i32.const {mp}) (i32.const {ml}))
                  (local.set $n (i32.add (local.get $n) (i32.const 1)))
                  (br $l)))
                (i32.const {ok})"#
            )
        }
        Guest::Alias { events, bytes } => {
            let (p, l) = img.bytes(&vec![b'a'; *bytes]);
            let events = (0..*events)
                .map(|i| GEvent::chat(&format!("a-{i}"), "x"))
                .collect();
            let (ok, addrs) = img.batch_result(&Ok(GBatch {
                events,
                ..Default::default()
            }));
            for e in addrs {
                img.w32(e + 64, p);
                img.w32(e + 68, l);
            }
            format!("(i32.const {ok})")
        }
        Guest::Leak(name) => {
            let (np, nl) = img.bytes(name.as_bytes());
            format!(
                r#"(call $secret (i32.const {np}) (i32.const {nl}) (i32.const {ret}))
                (call $log (i32.const 1) (i32.load (i32.const {ret4})) (i32.load (i32.const {ret8})))
                (i32.store (i32.const {err4}) (i32.load (i32.const {ret4})))
                (i32.store (i32.const {err8}) (i32.load (i32.const {ret8})))
                (i32.const {err})"#,
                err4 = err + 4,
                err8 = err + 8,
                ret4 = ret + 4,
                ret8 = ret + 8,
            )
        }
        Guest::PrintSecret(name) => {
            extra_imports = STDOUT_IMPORTS.into();
            let (np, nl) = img.bytes(name.as_bytes());
            let (ok, _) = img.batch_result(&Ok(GBatch::default()));
            format!(
                r#"(call $secret (i32.const {np}) (i32.const {nl}) (i32.const {ret}))
                (call $write (call $stdout) (i32.load (i32.const {ret4})) (i32.load (i32.const {ret8})) (i32.const {ret}))
                (if (i32.load8_u (i32.const {ret})) (then unreachable))
                (i32.const {ok})"#,
                ret4 = ret + 4,
                ret8 = ret + 8,
            )
        }
        Guest::Print(message) => {
            extra_imports = STDOUT_IMPORTS.into();
            let (mp, ml) = img.bytes(message.as_bytes());
            let (ok, _) = img.batch_result(&Ok(GBatch::default()));
            format!(
                r#"(call $write (call $stdout) (i32.const {mp}) (i32.const {ml}) (i32.const {ret}))
                (if (i32.load8_u (i32.const {ret})) (then unreachable))
                (i32.const {ok})"#
            )
        }
        Guest::WasiHttp => {
            extra_imports = r#"
  (import "wasi:http/outgoing-handler@0.2.0" "handle" (func $handle (result i32)))"#
                .into();
            let (ok, _) = img.batch_result(&Ok(GBatch::default()));
            format!("(drop (call $handle)) (i32.const {ok})")
        }
        Guest::WasiProbe => {
            extra_imports = r#"
  (import "wasi:sockets/instance-network@0.2.0" "instance-network" (func $network (result i32)))
  (import "wasi:sockets/ip-name-lookup@0.2.0" "resolve-addresses" (func $lookup (param i32 i32 i32 i32)))
  (import "wasi:sockets/tcp-create-socket@0.2.0" "create-tcp-socket" (func $tcp (param i32 i32)))
  (import "wasi:sockets/udp-create-socket@0.2.0" "create-udp-socket" (func $udp (param i32 i32)))
  (import "wasi:cli/environment@0.2.0" "get-environment" (func $env (param i32)))
  (import "wasi:cli/environment@0.2.0" "get-arguments" (func $args (param i32)))
  (import "wasi:filesystem/preopens@0.2.0" "get-directories" (func $dirs (param i32)))"#
                .into();
            let (ok, _) = img.batch_result(&Ok(GBatch::default()));
            let (e1, _) = img.batch_result(&Err("the guest sees environment variables".into()));
            let (e2, _) = img.batch_result(&Err("the guest sees arguments".into()));
            let (e3, _) = img.batch_result(&Err("the guest sees folders".into()));
            let (e4, _) = img.batch_result(&Err("the guest can look up names".into()));
            let (e5, _) = img.batch_result(&Err("the guest gets a TCP socket".into()));
            let (e6, _) = img.batch_result(&Err("the guest gets a UDP socket".into()));
            let (hp, hl) = img.bytes(b"127.0.0.1");
            format!(
                r#"(call $env (i32.const {ret}))
                (if (i32.load (i32.const {ret4})) (then (return (i32.const {e1}))))
                (call $args (i32.const {ret}))
                (if (i32.load (i32.const {ret4})) (then (return (i32.const {e2}))))
                (call $dirs (i32.const {ret}))
                (if (i32.load (i32.const {ret4})) (then (return (i32.const {e3}))))
                (call $lookup (call $network) (i32.const {hp}) (i32.const {hl}) (i32.const {ret}))
                (if (i32.eqz (i32.load8_u (i32.const {ret}))) (then (return (i32.const {e4}))))
                (call $tcp (i32.const 0) (i32.const {ret}))
                (if (i32.eqz (i32.load8_u (i32.const {ret}))) (then (return (i32.const {e5}))))
                (call $udp (i32.const 0) (i32.const {ret}))
                (if (i32.eqz (i32.load8_u (i32.const {ret}))) (then (return (i32.const {e6}))))
                (i32.const {ok})"#,
                ret4 = ret + 4,
            )
        }
    };
    let webhook_body = match webhook {
        Some((addr, echo)) => {
            let set_body = if echo {
                let p = addr + 4;
                format!(
                    "(i32.store8 (i32.const {d}) (i32.const 1)) (i32.store (i32.const {bp}) (local.get 6)) (i32.store (i32.const {bl}) (local.get 7))",
                    d = p + 16,
                    bp = p + 20,
                    bl = p + 24
                )
            } else {
                "(if (local.get 7) (then unreachable))".to_string()
            };
            format!("{set_body} (i32.const {addr})")
        }
        None => {
            let addr = img.reply_result(&None);
            format!("(i32.const {addr})")
        }
    };
    let heap = (img.end() + 7) & !7;
    let pages = heap / 65536 + 2;
    format!(
        r#"(module
  (import "{HOST}" "http-fetch" (func $fetch (param i32 i32 i32 i32 i32 i32 i32 i32 i32 i32)))
  (import "{HOST}" "get-secret" (func $secret (param i32 i32 i32)))
  (import "{HOST}" "get-config" (func $config (param i32)))
  (import "{HOST}" "log" (func $log (param i32 i32 i32))){extra_imports}
  (memory (export "memory") {pages})
  (global $heap (mut i32) (i32.const {heap}))
  (func (export "cabi_realloc") (param $old i32) (param $osz i32) (param $align i32) (param $nsz i32) (result i32)
    (local $p i32)
    (local.set $p (i32.and
      (i32.add (global.get $heap) (i32.sub (local.get $align) (i32.const 1)))
      (i32.xor (i32.sub (local.get $align) (i32.const 1)) (i32.const -1))))
    (global.set $heap (i32.add (local.get $p) (local.get $nsz)))
    (block $ok (loop $grow
      (br_if $ok (i32.le_u (global.get $heap) (i32.shl (memory.size) (i32.const 16))))
      (if (i32.eq (memory.grow (i32.const 1)) (i32.const -1)) (then unreachable))
      (br $grow)))
    (if (local.get $old) (then (memory.copy (local.get $p) (local.get $old) (local.get $osz))))
    (local.get $p))
  (func $eq (param $a i32) (param $al i32) (param $b i32) (param $bl i32) (result i32)
    (local $i i32)
    (if (i32.ne (local.get $al) (local.get $bl)) (then (return (i32.const 0))))
    (block $done (loop $l
      (br_if $done (i32.ge_u (local.get $i) (local.get $al)))
      (if (i32.ne (i32.load8_u (i32.add (local.get $a) (local.get $i)))
                  (i32.load8_u (i32.add (local.get $b) (local.get $i))))
        (then (return (i32.const 0))))
      (local.set $i (i32.add (local.get $i) (i32.const 1)))
      (br $l)))
    (i32.const 1))
  (func $poll (export "poll-events") (param $disc i32) (param $ptr i32) (param $len i32) (result i32)
    {poll_body})
  (func (export "webhook") (param i32 i32 i32 i32 i32 i32 i32 i32) (result i32)
    {webhook_body})
  (data (i32.const {BASE}) "{data}")
)"#,
        data = hex_data(&img.data),
    )
}

/// The parts of WASI 0.2 that the probe guests import.
const PROBE_WIT: [(&str, &str); 8] = [
    (
        "io.wit",
        "package wasi:io@0.2.0;
         interface error { resource error; }
         interface streams {
           use error.{error};
           variant stream-error { last-operation-failed(error), closed }
           resource output-stream {
             blocking-write-and-flush: func(contents: list<u8>) -> result<_, stream-error>;
           }
         }
         interface poll { resource pollable; }",
    ),
    (
        "random.wit",
        "package wasi:random@0.2.0;
         interface random { get-random-bytes: func(len: u64) -> list<u8>; }",
    ),
    (
        "clocks.wit",
        "package wasi:clocks@0.2.0;
         interface monotonic-clock {
           use wasi:io/poll@0.2.0.{pollable};
           subscribe-duration: func(when: u64) -> pollable;
         }",
    ),
    (
        "sockets.wit",
        "package wasi:sockets@0.2.0;
         interface network {
           resource network;
           enum error-code {
             unknown, access-denied, not-supported, invalid-argument, out-of-memory,
             timeout, concurrency-conflict, not-in-progress, would-block, invalid-state,
             new-socket-limit, address-not-bindable, address-in-use, remote-unreachable,
             connection-refused, connection-reset, connection-aborted, datagram-too-large,
             name-unresolvable, temporary-resolver-failure, permanent-resolver-failure,
           }
           enum ip-address-family { ipv4, ipv6 }
         }
         interface instance-network {
           use network.{network};
           instance-network: func() -> network;
         }
         interface ip-name-lookup {
           use network.{network, error-code};
           resource resolve-address-stream;
           resolve-addresses: func(network: borrow<network>, name: string) -> result<resolve-address-stream, error-code>;
         }
         interface tcp { resource tcp-socket; }
         interface udp { resource udp-socket; }
         interface tcp-create-socket {
           use network.{error-code, ip-address-family};
           use tcp.{tcp-socket};
           create-tcp-socket: func(address-family: ip-address-family) -> result<tcp-socket, error-code>;
         }
         interface udp-create-socket {
           use network.{error-code, ip-address-family};
           use udp.{udp-socket};
           create-udp-socket: func(address-family: ip-address-family) -> result<udp-socket, error-code>;
         }",
    ),
    (
        "http.wit",
        "package wasi:http@0.2.0;
         interface outgoing-handler { handle: func() -> u32; }",
    ),
    (
        "cli.wit",
        "package wasi:cli@0.2.0;
         interface stdout {
           use wasi:io/streams@0.2.0.{output-stream};
           get-stdout: func() -> output-stream;
         }
         interface environment {
           get-environment: func() -> list<tuple<string, string>>;
           get-arguments: func() -> list<string>;
         }",
    ),
    (
        "fs.wit",
        "package wasi:filesystem@0.2.0;
         interface types { resource descriptor; }
         interface preopens {
           use types.{descriptor};
           get-directories: func() -> list<tuple<descriptor, string>>;
         }",
    ),
    (
        "probe.wit",
        "package ygg-test:probe;
         world probe {
           include yggdrasil:connector/connector@0.1.0;
           import wasi:cli/environment@0.2.0;
           import wasi:filesystem/preopens@0.2.0;
           import wasi:cli/stdout@0.2.0;
           import wasi:http/outgoing-handler@0.2.0;
           import wasi:sockets/instance-network@0.2.0;
           import wasi:sockets/ip-name-lookup@0.2.0;
           import wasi:sockets/tcp-create-socket@0.2.0;
           import wasi:sockets/udp-create-socket@0.2.0;
           import wasi:random/random@0.2.0;
           import wasi:clocks/monotonic-clock@0.2.0;
         }",
    ),
];

/// Build the component of a guest.
pub fn component(guest: &Guest) -> Vec<u8> {
    let text = wat(guest);
    let mut module =
        wat::parse_str(&text).unwrap_or_else(|e| panic!("bad guest text: {e}\n{text}"));
    let mut resolve = Resolve::default();
    // The tests of yggd use this file too.
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../ygg-connect/wit");
    let (pkg, _) = resolve.push_dir(&dir).expect("the WIT contract parses");
    let wasi = matches!(
        guest,
        Guest::WasiProbe
            | Guest::WasiHttp
            | Guest::Print(_)
            | Guest::PrintSecret(_)
            | Guest::Raw(_)
    );
    let world = if wasi {
        let mut last = pkg;
        for (name, text) in PROBE_WIT {
            last = resolve.push_str(name, text).expect("probe WIT parses");
        }
        resolve.select_world(&[last], Some("probe")).unwrap()
    } else {
        resolve.select_world(&[pkg], Some("connector")).unwrap()
    };
    embed_component_metadata(&mut module, &resolve, world, StringEncoding::UTF8, false)
        .expect("embed the world");
    ComponentEncoder::default()
        .module(&module)
        .expect("a valid core module")
        .validate(true)
        .encode()
        .expect("encode the component")
}
