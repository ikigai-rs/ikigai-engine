//! Renderer-agnostic REPL engine.
//!
//! Parses a command line, issues it against the kernel, and reports the result.
//! It knows nothing about terminals or rendering — the plain line REPL, the
//! `ratatui` TUI, and a future `ratzilla` browser frontend all drive this same
//! engine and present the [`Action`] it returns however suits their medium.
//!
//! `source` is self-description-driven: rather than assuming an `in` argument, it
//! asks the target endpoint for its parameter contract (a `Meta` request rendered
//! as `application/json`) and routes by it — so an endpoint that reads a
//! differently-named argument, several arguments, or only a grammar binding is
//! handled correctly. A `key=value` word names a declared argument, once (a
//! repeat is refused, ledger #387); the
//! positional text or piped value fills the one argument left unnamed. The
//! contract is fetched through `issue`, so this works the same against a remote
//! kernel.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use futures::future::join_all;
use futures::FutureExt;
use ikigai_core::{
    ArgRef, Body, BoxFuture, Capability, Description, Expiry, FixedClock, InputSource, Iri,
    Provenance, ReprType, Representation, Request, Scope, Space, Spawner, Thread, TraceEvent,
    Tracer, Verb,
};
use ikigai_resolve::{CacheStatus, RequestContext, Resolver};
use std::panic::AssertUnwindSafe;

use crate::fanout::{self, FanOut};
use crate::suggest;
use std::collections::BTreeSet;

/// A request and the exact contract lookup used to route it. The outer option
/// distinguishes a skipped lookup from an unsuccessful one, so a host policy never
/// retries Meta merely because routing could not read it. This lives only until dispatch.
#[derive(Clone)]
pub(crate) struct RoutedRequest {
    request: Request,
    contract: Option<Option<Description>>,
}

impl From<Request> for RoutedRequest {
    fn from(request: Request) -> Self {
        Self {
            request,
            contract: None,
        }
    }
}

impl std::ops::Deref for RoutedRequest {
    type Target = Request;
    fn deref(&self) -> &Request {
        &self.request
    }
}

impl std::ops::DerefMut for RoutedRequest {
    fn deref_mut(&mut self) -> &mut Request {
        &mut self.request
    }
}

/// A pipe stage's output: its raw bytes plus the cache provenance (expiry + golden
/// threads) to hand the next stage, so cacheability flows down the pipeline. The
/// downstream stage resolves with this as its upstream [`Provenance`], and the
/// kernel folds it into the result — a transform is no more cacheable than its input.
/// The bytes stay bytes: a plain `|` passes any representation (a PDF, an image)
/// through untouched; only the inherently textual surfaces — the `..` item split
/// and the terminal display — decode, each with an error naming what needed text.
#[derive(Clone)]
pub(crate) struct Staged {
    pub(crate) bytes: Vec<u8>,
    expiry: Expiry,
    threads: BTreeSet<Thread>,
    /// The media type the stage was served as, parameters included — `None` for a join
    /// (fork branches or mapped items rejoined with newlines), which is newline-joined text
    /// whatever its parts were. Read by `urn:plan:eval` (a resource has to say what it
    /// answered with) and by the `source` command's picture hint (ledger #983).
    pub(crate) media: Option<ReprType>,
}

impl From<Representation> for Staged {
    fn from(representation: Representation) -> Self {
        let expiry = representation.expiry;
        let threads = representation.threads().clone();
        Staged {
            media: Some(representation.repr_type),
            bytes: representation.bytes,
            expiry,
            threads,
        }
    }
}

impl Staged {
    /// The provenance this stage hands to the next.
    pub(crate) fn provenance(&self) -> Provenance {
        Provenance::new(self.expiry, self.threads.clone())
    }

    /// This output as also depending on `upstream`: the most restrictive expiry of the two,
    /// and both sets of threads. Maps fold their list in this way (ledger #2654, #2665),
    /// since each item's requests hang from the item alone.
    pub(crate) fn depending_on(mut self, upstream: Provenance) -> Staged {
        self.expiry = self.expiry.most_restrictive(upstream.expiry);
        self.threads.extend(upstream.threads);
        self
    }

    /// The output as owned text — the terminal display surface. A binary
    /// representation flows *through* a pipe fine; what it can't do is be
    /// printed, so the error points at the `sink` terminal that stores it.
    pub(crate) fn into_text(self) -> Result<String, String> {
        let len = self.bytes.len();
        String::from_utf8(self.bytes).map_err(|_| {
            format!(
                "output is not UTF-8 text ({len} bytes) — pipe it into a `sink` to store the bytes"
            )
        })
    }
}

/// A pipe stage's output handed on as the body its endpoint produced (ledger #2286): to
/// be ATTACHED to the next stage's request, never collected by the engine in between.
/// Only a stage whose next stage is one request (`source` or `sink`) answers one
/// ([`hands_on_a_body`]); a stage feeding a fork, a `..` map or the end of the line answers
/// a collected [`Staged`].
pub(crate) struct Piped {
    pub(crate) body: Body,
    expiry: Expiry,
    threads: BTreeSet<Thread>,
}

impl From<Representation<Body>> for Piped {
    fn from(representation: Representation<Body>) -> Self {
        Piped {
            expiry: representation.expiry,
            threads: representation.threads().clone(),
            body: representation.bytes,
        }
    }
}

impl Piped {
    /// The provenance this stage hands to the next, as [`Staged::provenance`].
    pub(crate) fn provenance(&self) -> Provenance {
        Provenance::new(self.expiry, self.threads.clone())
    }
}

/// What flows along a pipe between two stages: collected bytes, or a body to attach.
pub(crate) enum Flow {
    Staged(Staged),
    Piped(Piped),
}

/// Whether a stage followed by `next` answers its body for `next` to be handed
/// ([`Piped`]) rather than collected bytes: only when `next` is a `|` into one request, a
/// `source` or a `sink`.
///
/// ★ A fork's branches and a `..` map's items each read the value, so a one-shot body would
/// be read once and refused (`Conflict`) for the rest. The value is COLLECTED ONCE instead,
/// by the kernel under the run's byte budget as the upstream answers, rather than spilled:
/// every branch is then handed the same bytes (the fork's join and the map's item split
/// read them whole anyway), refused `OverBudget` past the budget, and nothing depends on a
/// spill store being bound. So is the line's last answer, which the printer shows.
fn hands_on_a_body(next: Option<&Step>) -> bool {
    matches!(
        next,
        Some(Step {
            connector: Connector::Pipe,
            node: Node::Source(_) | Node::Sink(_),
        })
    )
}

/// The neutral upstream for the first stage of a pipeline (no pipe feeds it): a
/// `Never`/empty provenance folds as the identity, so the first stage resolves on
/// its own merits.
pub(crate) fn root_provenance() -> Provenance {
    Provenance::new(Expiry::Never, BTreeSet::new())
}

/// Join several stage outputs (fork branches or mapped items) into one, combining
/// their provenance: the result is cacheable only if *every* part is (the most
/// restrictive expiry wins), and depends on the union of their threads.
pub(crate) fn combine_outputs(parts: Vec<Staged>) -> Staged {
    let mut expiry = Expiry::Never;
    let mut threads = BTreeSet::new();
    let mut bytes = Vec::new();
    for (index, part) in parts.into_iter().enumerate() {
        expiry = expiry.most_restrictive(part.expiry);
        threads.extend(part.threads);
        if index > 0 {
            bytes.push(b'\n');
        }
        bytes.extend_from_slice(&part.bytes);
    }
    Staged {
        bytes,
        expiry,
        threads,
        media: None,
    }
}

use crate::config;

mod bind;
mod why;
pub use why::{Viewer, COMMANDS};

/// Help text shown by the `help` command (and the TUI's hint line links to it).
pub const HELP: &str = "\
commands:
  source <iri> [input]       SOURCE a resource; `input` is routed to its declared argument
  source <iri> key=value …   name arguments; positional/pipe fills the one left unnamed
  source a [input] | b | c   pipeline: `|` pipes the whole output into the next stage
  source a [input] .. b      map: run `b` per newline-item of `a`'s output, rejoin
  source a | ( b ; c )       fork: fan the input to each branch, join their outputs
  source … as-of=<instant>   resolve the whole line AS OF an RFC 3339 instant: a temporal
                             corridor `urn:ctx:time:<instant>` pins every clock it reaches
                             (also on `trace` and `cache`; in-process kernel only)
  plan <spec>                render a pipeline as an ik:Process graph (Turtle) instead of running it
  execute <spec> [k=v …]     resolve <spec> and EXECUTE the ik:Process graph it returns;
                             each k=v the resource does not take is a plan parameter
                             (`run`, its old name, still works this release and says so)
  sink <iri> [k=v …] <content>  SINK into a resource: leading k=v name declared args, the rest is content
                               A closed contract refuses an undeclared leading name=value.
                               To write a=b as text, use content=\"a=b\".
  source a | sink <iri> [k=v …]  pipeline write-terminal: store the piped value as the sink's content
  delete <iri> [k=v …]       DELETE a resource (the delete verb)
  exists <iri> [k=v …]       EXISTS: ask whether a resource is there, without reading it
  describe <iri> [type]      META a resource; `type` defaults to text/turtle
  bind <name> = <verb> <iri> [k=v …]
                             bind a NAME to a request in the host's names atom: each k=v is
                             FIXED, checked against the target's contract; a `{var}` in a
                             template name fills the target IRI or a WHOLE value (`id={id}`);
                             binding a plan (`urn:plan:eval in=<plan>`) copies its inputs.
                             `bind` alone lists the names; verbs: source sink exists delete forward
  unbind <name>              remove a name from the host's names atom
  (<sexpr>)                  evaluate a Lisp form (leading `(` routes to urn:lisp:eval)
  :lisp                      enter multi-line Lisp mode; a blank line evaluates, `:lisp` cancels
  :load <uri> [cap=<scope>]  read a script resource and evaluate it as Lisp (cap= narrows first)
  script <iri> [k=v …]       run the `.iki` script stored at <iri>: its REPL lines in order, each
                             k=v one of its `# @param`s, stopping at its first failing line
  cache <iri> [args]         report whether resolving it would hit the cache (no resolve)
  cap [scope|profile…]       show the session capability, narrow it, or `cap reset`
                             (profiles combine: `cap read-only lisp`);
                             (`net-<host>` is shorthand for the `urn:cap:net:<host>` scope;
                             a word that is not a `urn:cap:` scope or a profile is refused);
                             narrowing is REVERSIBLE: `cap reset` widens back to the identity
  cap seal [scope|profile…]  hand-off: narrow as above (or keep the current capability) and
                             make it the session's FLOOR, one-way — `cap reset` never rises
                             above it again, and `login` and `logout` are refused
  login [scope…] / logout    set the session identity to the minted `scope`s (the identity `cap
                             reset` returns to), or drop to the floor — auth-scheme-agnostic
                             (also `sink urn:host:login <scope…>` / `sink urn:host:logout`);
                             refused once the session is sealed
  trace [--defaults] <iri> [args]
                            resolve a resource and show its path; --defaults includes defaulted inputs
  explain <iri> [verb] [scopes=…]  a DRY RUN of resolving it (nothing is invoked): rewrites, each
                             space in the chain and what it did, the door and bindings that would
                             answer, the scopes the capability lacks; plus whether it is cached
                             now. `scopes=a,b` answers for a narrower capability; as=text/turtle
  why <iri>                  why the last read of it was not cached (the kernel's uncached log)
  dependents <thread>        what cutting a golden thread would recompute (a thread is a
                             resource's IRI, or urn:kernel:bindings); as=text/turtle
  show <iri> [args]          draw a resource that answers image/svg+xml (urn:diagram:kernel,
                             urn:diagram:arrangement of=<iri>): write it to a file and open it
  config [key=value]         show settings, or save one (e.g. config keybindings=emacs)
  list                       list the resources bound in the current space
  demo [on|off]              show or toggle the interactive runbook (urn:runbook:*)
  history [on|off]           show or toggle persisting command history across runs
  clear                      clear the visible output (history is kept)
  help                       show this help
  quit                       exit

arguments:
  `key=value` sets an argument by name (`key` must be a declared argument of the
  target, so a misspelled name is refused); any other word is positional and fills
  the one argument left unnamed. to send text that holds `=`, name its argument:
  `in=\"a=b\"`.
  `key=<iri>` sends a REFERENCE to the resource, not text: the target's contract decides
  whether it reads the referent, takes the IRI, or reads the body itself. quote the value,
  `key=\"<iri>\"`, to send the text `<iri>` instead.
  each name is given once: `graph=A graph=B` is refused, never narrowed to one value.

quoting:
  wrap a word in \"…\" to keep `|`, `..`, `(`, `)`, `;`, or spaces literal inside an
  IRI or input; \\\" is a literal quote and \\\\ a literal backslash.
  a `sink` content is VERBATIM (spaces, JSON, Turtle and quotes kept) with one exception:
  content that is ONE quoted token, `sink <iri> \"a note\"`, is unquoted by the same rules
  (stores: a note). To store the quote marks, escape them: `sink <iri> \"\\\"a note\\\"\"`.

stdin (an `ikigai -c` batch whose stdin is not a terminal):
  stdin is read once, by the first command that wants it: a `sink` given no content (so a
  secret never reaches the command line), a `delete` given none whose target declares
  `content`, or a `source` stage with no value and exactly one REQUIRED argument unfilled.
  The read waits 2s for a first byte, then goes without it and says so on stderr, so a pipe
  nobody writes (a supervisor's, an agent's) costs 2s. `< /dev/null` answers at once: an
  empty body for a `sink`, no value for a `delete` or `source`.

try:
  source urn:iki:fn:toUpper resource-oriented computing
  source urn:demo:echo/hello
  source urn:demo:greet greeting=Hello name=World
  source urn:demo:greet Hello name=World
  source urn:iki:fn:toUpper hello | urn:iki:fn:toUpper
  source urn:tz:now zone=UTC as-of=2026-09-25T18:00Z
  source urn:iki:fn:toUpper \"a | b\"
  source urn:demo:split \"a,b,c\" .. urn:iki:fn:toUpper
  source urn:demo:split \"a,b,c\" | ( urn:iki:fn:toUpper ; urn:iki:fn:reverseList )
  plan urn:iki:fn:toUpper hello | urn:iki:fn:toUpper
  sink urn:file:plan.ttl content=\"…the Turtle `plan` printed…\"
  run urn:file:plan.ttl
  sink urn:file:notes.txt remember the milk
  source urn:iki:fn:toUpper hello | sink urn:file:shout.txt
  source urn:file:notes.txt
  exists urn:file:notes.txt
  (+ 1 2)
  (source \"urn:iki:fn:toUpper\" \"hi\")
  cap read-only ; sink urn:file:notes.txt nope   (write now refused)
  describe urn:iki:fn:toUpper text/turtle";

/// One evaluated request: the line the user typed, what came back, and how the
/// kernel's cache served it.
pub struct Entry {
    pub input: String,
    pub result: Result<String, String>,
    pub cache: CacheStats,
    /// The typed error behind a failed `result`, when a resolution failed (ledger #3080).
    ///
    /// `result`'s `Err` is the message a face prints, with the engine's help added (a
    /// near-name suggestion, the argument a contract declares). A face that says errors in
    /// its own words (a door that turns a [`Conflict`](ikigai_core::Error::Conflict) into a
    /// sentence for a player) reads the variant here instead of wrapping the `Resolver` to
    /// capture it.
    ///
    /// `Some` only when `result` is `Err` and that message carries a resolver error the
    /// line hit; when several failed (fork branches), the last one the message carries.
    /// `None` on success, and on an error the engine raised itself (an unknown command, a
    /// line that does not parse), which has no typed error behind it.
    pub error: Option<ikigai_core::Error>,
}

/// A tally of the cache outcomes across the (possibly many) requests one input
/// line issues — a pipeline stage, a fork branch, and a mapped item each count.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub struct CacheStats {
    hits: u32,
    misses: u32,
    uncacheable: u32,
}

impl CacheStats {
    fn record(&mut self, status: CacheStatus) {
        match status {
            CacheStatus::Hit => self.hits += 1,
            CacheStatus::Miss => self.misses += 1,
            CacheStatus::Uncacheable => self.uncacheable += 1,
        }
    }

    /// Fold another tally into this one — used to summarise a `-c` batch.
    pub fn merge(&mut self, other: CacheStats) {
        self.hits += other.hits;
        self.misses += other.misses;
        self.uncacheable += other.uncacheable;
    }

    /// A compact label for the outcome — `None` when nothing was issued (e.g.
    /// `list`, `help`, or a command that errored before resolving). A single
    /// request reads as one word; several stages summarise their mix.
    pub fn label(&self) -> Option<String> {
        match (self.hits, self.misses, self.uncacheable) {
            (0, 0, 0) => None,
            (1, 0, 0) => Some("cached".to_string()),
            (0, 1, 0) => Some("computed".to_string()),
            (0, 0, 1) => Some("uncacheable".to_string()),
            _ => {
                let mut parts = Vec::new();
                let mut push = |n: u32, what: &str| {
                    if n > 0 {
                        parts.push(format!("{n} {what}"));
                    }
                };
                push(self.hits, "cached");
                push(self.misses, "computed");
                push(self.uncacheable, "uncacheable");
                Some(parts.join(" · "))
            }
        }
    }
}

/// What the frontend should do with an evaluated line.
pub enum Action {
    /// Display this request/response.
    Output(Entry),
    /// Show [`HELP`].
    Help,
    /// Clear the visible output. Command history is kept.
    Clear,
    /// Leave the REPL.
    Quit,
    /// Empty line — do nothing.
    Noop,
}

/// Holds the resolver (a local or remote kernel) and turns input lines into
/// [`Action`]s.
/// A one-shot piped-stdin payload: the bytes, or a way to obtain them when they are first
/// needed. See [`Engine::set_piped_input_with`] for why the second variant exists.
enum PipedInput {
    Ready(Vec<u8>),
    /// `None` from the reader means stdin offered NOTHING (an idle descriptor): the sink is
    /// then sent with no `content` at all, never with an empty one.
    ///
    /// The second field, when present, answers WITHOUT reading whether stdin is already at
    /// its end having offered nothing (`/dev/null`, a closed empty pipe, a file read to its
    /// end). See [`Engine::set_piped_input_probed`].
    ///
    /// The reader is handed the NAME of the argument the bytes will fill (`content` for a
    /// sink or a delete, the routed argument for a `source` stage), so a host that gives up
    /// on an idle stdin can say which argument to name instead (ledger #2886).
    Deferred(StdinReader, Option<StdinProbe>),
}

/// A deferred stdin reader, handed the name of the argument its bytes will fill.
type StdinReader = Box<dyn FnOnce(&str) -> Option<Vec<u8>>>;

/// Answers, without reading, whether stdin is already at its end having offered nothing.
type StdinProbe = Box<dyn Fn() -> bool>;

impl PipedInput {
    /// Whether this stdin may still offer a value: not KNOWN to be empty. A reader with no
    /// probe cannot be asked, so it may (ledger #1305).
    fn may_offer(&self) -> bool {
        match self {
            PipedInput::Ready(bytes) => !bytes.is_empty(),
            PipedInput::Deferred(_, Some(ended_empty)) => !ended_empty(),
            PipedInput::Deferred(_, None) => true,
        }
    }

    /// Take the bytes: the ready ones, or whatever the deferred reader finds for `argument`,
    /// the name of the argument they will fill.
    fn read(self, argument: &str) -> Option<Vec<u8>> {
        match self {
            PipedInput::Ready(bytes) => Some(bytes),
            PipedInput::Deferred(read, _) => read(argument),
        }
    }
}

pub struct Engine {
    resolver: Arc<dyn Resolver>,
    /// Cache outcomes recorded by [`run`](Self::run) during the current `eval`.
    /// Interior-mutable so the `&self` resolution path can tally without
    /// threading an accumulator through every stage; the REPL is single-threaded.
    cache: Cell<CacheStats>,
    /// The session's current authority — every request resolves under it. It starts at
    /// `identity`, and the `cap` command narrows it. ⚠ Narrowing is REVERSIBLE: `cap
    /// reset`, `login` and `logout` widen it again, up to [`floor`](Self::floor), though a
    /// sealed session refuses the typed `login` and `logout`. That is
    /// what the runbook, the tutorial and the web demo rely on (narrow, show a refusal,
    /// reset). To hand a session to someone who must NOT widen it back, seal it
    /// (`cap seal`, [`seal`](Self::seal)), which lowers the floor itself.
    capability: RefCell<Capability>,
    /// The identity `cap reset` returns to: the authority the session was opened with, or
    /// the one a [`login`](Self::login) established (e.g. a browser passkey's per-client
    /// identity). Never above `floor`. Interior-mutable so a host can swap it at runtime.
    identity: RefCell<Capability>,
    /// The most authority this session can ever hold again — what `logout` returns to and
    /// what `login` is clamped to. It starts at the identity the engine was built with
    /// (root for [`new`](Self::new), the scoped identity for
    /// [`with_identity`](Self::with_identity)) and only ever LOWERS, by `cap seal`.
    floor: RefCell<Capability>,
    /// Whether `cap seal` has lowered the floor. Reported by `cap`, `login` and the other
    /// identity replies, so a sealed session says so.
    sealed: Cell<bool>,
    /// Whether a `source` that answers a picture (`image/*`) prints a one-line hint instead of
    /// the bytes (ledger #983). Off by default; a face turns it on when its output is a person
    /// at a terminal ([`set_picture_hint`](Self::set_picture_hint)).
    picture_hint: Cell<bool>,
    /// Named capability profiles a host registers (e.g. `freebusy` → a set of
    /// `urn:cap:` scopes), so `cap <name>` reads friendlier than a scope list.
    profiles: RefCell<HashMap<String, Vec<String>>>,
    /// The scheduler (as a [`Spawner`]) a host injects so `( a ; b )` forks and `..`
    /// maps over single `source` stages resolve concurrently on it. Absent ⇒ those
    /// run sequentially (the default; the browser frontend has no scheduler).
    spawner: Option<Arc<dyn Spawner>>,
    /// The `:lisp` multi-line buffer. `Some` while in Lisp mode: each subsequent
    /// line accumulates here until a blank line (submit) or another `:lisp`
    /// (cancel). `None` in the normal verb-grammar mode. Interior-mutable so the
    /// `&self` eval path can toggle and accumulate; the REPL is single-threaded.
    lisp_buffer: RefCell<Option<Vec<String>>>,
    /// The IRIs of the `script` commands running inside one another now, outermost first, so
    /// a script that runs itself (or one deeper than [`crate::script::MAX_DEPTH`]) is refused
    /// instead of recursing without end.
    pub(crate) scripts: RefCell<Vec<String>>,
    /// Whether an automatic fan-out width hint may be appended to the requests of a
    /// fork/map whose target declares it reads `needs=` (see [`crate::fanout`]).
    /// **Off unless a host turns it on**: routing by width changes *which backend*
    /// answers, and `ikigai-browse` folds model identity into a durable archive key —
    /// so silent width-based routing would write "which backend answered depends on how
    /// many siblings the request happened to have" permanently into a store.
    width_routing: bool,
    /// The widest fan-out this line performed, for [`last_fan_out`](Self::last_fan_out).
    /// Recorded whether or not anything was routed, and on the sequential path too: "you
    /// asked for ten and got one" is the fact an operator most needs, and from outside
    /// the process a serialized fan-out and a slow server look identical.
    fan_out: RefCell<Option<FanOut>>,
    /// The targets whose contract this line could not READ, for
    /// [`last_contract_notes`](Self::last_contract_notes) (ledger #98). Argument routing
    /// fails open without a contract, so this is the only place that says it happened.
    contract_notes: RefCell<Vec<ContractNote>>,
    /// The resolver errors this line explained, in order, for [`Entry::error`] (ledger
    /// #3080). Cleared with the rest of the line's state.
    failures: RefCell<Vec<ikigai_core::Error>>,
    /// A one-shot piped-stdin payload for a batch (`-c`) run. When the CLI is fed content on a
    /// non-TTY stdin (`… | ikigai -c 'sink <iri>'`), the first content-less `sink` uses this as
    /// its `content` — so a secret can be piped in and never touch the command line (argv/`ps`)
    /// or the shell history. `take`n on use, so it feeds exactly one write.
    piped_input: RefCell<Option<PipedInput>>,
    /// The doors a temporal corridor binds when a line says `as-of=<instant>` — the HOST's to
    /// supply ([`with_as_of_doors`](Self::with_as_of_doors)), because which time names a
    /// corridor rebinds is a fact about the host's topology, not the grammar's. `None` ⇒
    /// `as-of=` is refused, never ignored.
    as_of_doors: Option<Arc<dyn Space>>,
    /// The resolution chain the CURRENT line resolves in — every stage, fork branch, mapped
    /// item, contract fetch and cache probe of the line reads it, so a pipeline runs inside
    /// ONE chain (`Kernel::issue_with_incoming_in` per stage) rather than pinning its first
    /// stage and resolving the rest live. [`host_scope`](Self::host_scope) outside an `as-of=`
    /// line, and restored after one, so nothing leaks into the next line: a per-request
    /// corridor needs no session state, which is why this is not (yet) a `scope` command.
    scope: RefCell<Scope>,
    /// The chain every line starts from, the HOST's to set
    /// ([`with_scope`](Self::with_scope)): empty unless it set one, so an engine with no scope
    /// issues exactly what it always did. An `as-of=` line stacks its corridor inside it.
    host_scope: Scope,
    /// What `show` hands a picture to — the FACE's to supply ([`with_viewer`](Self::with_viewer)),
    /// because writing a file and opening it is a fact about the medium, not the grammar (a
    /// browser frontend draws it inline; a terminal cannot). `None` ⇒ `show` is refused by name.
    viewer: Option<Arc<dyn why::Viewer>>,
    /// What this host is and how to replace it, named under an unresolved name (ledger #288)
    /// — the HOST's to supply ([`with_host_build`](Self::with_host_build)), because only the
    /// binary that IS the kernel knows its own version. `None` ⇒ the message is unchanged.
    host_build: Option<HostBuild>,
    /// The resource holding this host's names, which `bind` and `unbind` write (ledger
    /// #2509) — the HOST's to name ([`with_names_atom`](Self::with_names_atom)). `None` ⇒
    /// both are refused by name.
    names_atom: Option<Iri>,
}

/// The running build and the command that replaces it, for [`Engine::with_host_build`].
#[derive(Clone, Debug)]
struct HostBuild {
    version: String,
    upgrade: String,
}

/// The name a temporal corridor is injected under: `urn:ctx:time:` + the instant in canonical
/// RFC 3339 UTC (`2026-09-25T18:00:00Z`). The name IS the corridor's cache identity (core keys
/// the chain by corridor names, never by the clock), so two spellings of one instant must name
/// one corridor — hence the canonical form, not what the caller typed.
pub const AS_OF_CORRIDOR_PREFIX: &str = "urn:ctx:time:";

/// The reserved argument that pins a whole line to one instant. Reserved the way `as` is: it
/// is peeled off every stage before argument routing, so it never reaches an endpoint and can
/// never be mistaken for positional input.
pub(crate) const AS_OF: &str = "as-of";

/// An `as-of=` instant, parsed: its canonical spelling (the corridor's name) and the epoch
/// milliseconds its derived clock reads.
#[derive(Clone, Debug, PartialEq, Eq)]
struct AsOf {
    canonical: String,
    millis: u64,
}

/// Parse an `as-of=` value: RFC 3339, with the seconds optional (`2026-09-25T18:00Z` is how
/// people write an instant, and how the design notes do). A pre-1970 instant is refused —
/// the kernel's `Time` is unsigned milliseconds.
fn parse_as_of(raw: &str) -> Result<AsOf, String> {
    use chrono::{DateTime, SecondsFormat, Utc};
    let with_seconds = |raw: &str| -> Option<String> {
        let (date, time) = raw.split_once('T')?;
        let offset_at_five = matches!(time.as_bytes().get(5), Some(b'Z' | b'z' | b'+' | b'-'));
        (time.len() > 5 && offset_at_five)
            .then(|| format!("{date}T{}:00{}", &time[..5], &time[5..]))
    };
    let parsed = DateTime::parse_from_rfc3339(raw)
        .ok()
        .or_else(|| with_seconds(raw).and_then(|s| DateTime::parse_from_rfc3339(&s).ok()))
        .ok_or_else(|| {
            format!(
                "`{AS_OF}={raw}` is not an instant — write RFC 3339 with an offset, e.g. \
                 {AS_OF}=2026-09-25T18:00Z or {AS_OF}=2026-09-25T11:00:00-07:00"
            )
        })?
        .with_timezone(&Utc);
    let millis = u64::try_from(parsed.timestamp_millis()).map_err(|_| {
        format!("`{AS_OF}={raw}` is before 1970; the kernel's clock cannot read it")
    })?;
    Ok(AsOf {
        canonical: parsed.to_rfc3339_opts(SecondsFormat::AutoSi, true),
        millis,
    })
}

/// Peel every `as-of=` word out of a parsed line — from any stage, branch or sink terminal —
/// and return the one instant they name. The line runs in ONE chain, so where the word sits
/// does not change what it means; two words naming DIFFERENT instants are refused (two
/// spellings of the same instant are one).
fn take_as_of(pipeline: &mut Pipeline) -> Result<Option<AsOf>, String> {
    fn words(words: &mut Vec<Word>, found: &mut Option<AsOf>) -> Result<(), String> {
        let mut error = None;
        words.retain(|word| match word.split_once('=') {
            Some((AS_OF, raw)) => {
                match parse_as_of(raw) {
                    Ok(as_of) => match found {
                        Some(prior) if *prior != as_of => {
                            error = Some(format!(
                                "a line resolves as of ONE instant, and this one names two: \
                                 {} and {}",
                                prior.canonical, as_of.canonical
                            ))
                        }
                        _ => *found = Some(as_of),
                    },
                    Err(e) => error = Some(e),
                }
                false
            }
            _ => true,
        });
        error.map_or(Ok(()), Err)
    }
    fn node(node: &mut Node, found: &mut Option<AsOf>) -> Result<(), String> {
        match node {
            Node::Source(w) | Node::Sink(w) => words(w, found),
            Node::Fork(branches) => branches.iter_mut().try_for_each(|b| walk(b, found)),
        }
    }
    fn walk(pipeline: &mut Pipeline, found: &mut Option<AsOf>) -> Result<(), String> {
        node(&mut pipeline.first, found)?;
        pipeline
            .rest
            .iter_mut()
            .try_for_each(|step| node(&mut step.node, found))
    }
    let mut found = None;
    walk(pipeline, &mut found)?;
    Ok(found)
}

impl Engine {
    /// An engine that resolves with full (root) authority — the trusted,
    /// same-process default.
    pub fn new(resolver: impl Resolver + 'static) -> Self {
        Self::with_identity(resolver, Capability::root())
    }

    /// An engine whose session authority is derived from a caller's identity.
    /// The session starts at `identity`, `cap reset` returns to it, and it is also the
    /// session's [`floor`](Self::floor): `logout` returns to it (not root), and `login`
    /// cannot rise above it.
    pub fn with_identity(resolver: impl Resolver + 'static, identity: Capability) -> Self {
        Self {
            resolver: Arc::new(resolver),
            cache: Cell::new(CacheStats::default()),
            capability: RefCell::new(identity.clone()),
            floor: RefCell::new(identity.clone()),
            sealed: Cell::new(false),
            picture_hint: Cell::new(false),
            identity: RefCell::new(identity),
            profiles: RefCell::new(HashMap::new()),
            spawner: None,
            width_routing: false,
            fan_out: RefCell::new(None),
            contract_notes: RefCell::new(Vec::new()),
            failures: RefCell::new(Vec::new()),
            lisp_buffer: RefCell::new(None),
            scripts: RefCell::new(Vec::new()),
            piped_input: RefCell::new(None),
            as_of_doors: None,
            scope: RefCell::new(Scope::empty()),
            host_scope: Scope::empty(),
            viewer: None,
            host_build: None,
            names_atom: None,
        }
    }

    /// Name this host's build under every unresolved name (ledger #288): `version` is how the
    /// running binary names itself (`ikigai 0.1.63`) and `upgrade` the command that installs
    /// a newer one. An unresolved name may be a typo or a resource this build does not
    /// bind. A newer release may bind it; the message recommends upgrading only if a
    /// newer release is available.
    ///
    /// ```text
    /// error: no endpoint resolved for urn:iki:fn:toUpper
    ///        this host is ikigai 0.1.18, and it binds no such name
    ///        a newer release may bind it; if a release newer than this build is available: cargo install --locked ikigai-cli
    /// ```
    ///
    /// It does not guess WHICH version introduced the name: that needs an index of names by
    /// release, which does not exist. Set it only where this process IS the kernel answering:
    /// a client attached to another host would be naming the wrong build.
    pub fn with_host_build(
        mut self,
        version: impl Into<String>,
        upgrade: impl Into<String>,
    ) -> Self {
        self.host_build = Some(HostBuild {
            version: version.into(),
            upgrade: upgrade.into(),
        });
        self
    }

    /// Enable `as-of=<instant>`: the doors a temporal corridor binds. A line carrying
    /// `as-of=` then resolves in `Scope::with_named_at(urn:ctx:time:<instant>, doors, clock)` —
    /// the corridor AND the clock derived from its instant in one call (ledger #517), so an
    /// endpoint sees the same pinned time whether it resolves `urn:time:now` or reads
    /// `inv.now()`.
    ///
    /// The doors must not name themselves (`.named(iri)`): the corridor's identity is its
    /// instant, and core refuses a self-named space injected under another name. Such doors
    /// make every `as-of=` line an error rather than a panic.
    pub fn with_as_of_doors(mut self, doors: Arc<dyn Space>) -> Self {
        self.as_of_doors = Some(doors);
        self
    }

    /// Run every request this engine issues inside `scope`: a host's corridor, such as a
    /// player's personal corridor at a game door. `source`, `sink`, `exists`, `delete`, the
    /// `Meta` that fetches a contract, attached bodies, cache checks, forks and maps, stored
    /// plans and the views all resolve in it, and an `as-of=` line stacks its temporal corridor
    /// inside it. This replaces a [`Resolver`] wrapper that adds the corridor to each issue
    /// method, where a method it misses silently resolves outside the corridor.
    ///
    /// Name the corridor ([`Scope::with_named`]): the name is its cache identity, so sessions
    /// holding one name share cache entries. An anonymous corridor ([`Scope::with`]) shares
    /// them only with clones of this very scope.
    ///
    /// A scope is spaces and a clock held in this process, so it needs an in-process kernel.
    /// Over a resolver that cannot carry one (a wire resolver, by the trait's defaults) every
    /// request is refused and `cache` answers `not cached`; nothing resolves outside it.
    ///
    /// A scope covers REQUESTS. [`Resolver::entries`] takes no chain, so `list`,
    /// [`entries`](Self::entries) and the near-name suggestion under an unresolved name read
    /// the root's catalog, without the corridor's names.
    pub fn with_scope(mut self, scope: Scope) -> Self {
        self.scope = RefCell::new(scope.clone());
        self.host_scope = scope;
        self
    }

    /// The chain a line resolves in: the host's ([`with_scope`](Self::with_scope), empty unless
    /// it set one), with an `as-of=` line's temporal corridor innermost.
    fn as_of_scope(&self, as_of: Option<&AsOf>) -> Result<Scope, String> {
        let Some(as_of) = as_of else {
            return Ok(self.host_scope.clone());
        };
        let doors = self.as_of_doors.as_ref().ok_or_else(|| {
            format!(
                "`{AS_OF}=` needs a host that supplies time doors, and this one does not — a \
                 `--connect` session resolves on the far kernel, which owns its own topology"
            )
        })?;
        if let Some(own) = doors.id() {
            return Err(format!(
                "`{AS_OF}=` cannot inject the host's time doors: they name themselves `{}`, and \
                 a temporal corridor is named for its instant",
                own.as_str()
            ));
        }
        let name = Iri::parse(format!("{AS_OF_CORRIDOR_PREFIX}{}", as_of.canonical))
            .map_err(|e| e.to_string())?;
        Ok(self.host_scope.clone().with_named_at(
            name,
            Arc::clone(doors),
            Arc::new(FixedClock::at(as_of.millis)),
        ))
    }

    /// Run `body` with `scope` as the line's chain, restoring the previous chain after — so a
    /// nested run (a stored plan's pipeline) cannot leak its chain into the rest of the line.
    async fn in_scope<T>(&self, scope: Scope, body: impl Future<Output = T>) -> T {
        let previous = self.scope.replace(scope);
        let out = body.await;
        *self.scope.borrow_mut() = previous;
        out
    }

    /// The chain the current line resolves in (cheap: an `Arc` clone, or nothing).
    fn line_scope(&self) -> Scope {
        self.scope.borrow().clone()
    }

    /// Provide a one-shot piped-stdin payload LAZILY: `read` runs only if a content-less
    /// `sink` actually asks for it.
    ///
    /// The eager version hung. Reading stdin to EOF before running the commands blocks
    /// whenever stdin is a non-TTY that never closes — an inherited pipe from an editor, a
    /// test harness, launchd — so `ikigai -c 'source …' > file` waited forever for input no
    /// command wanted. `is_terminal()` does not distinguish "a pipe with data" from "a pipe
    /// nobody will ever write to", and nothing can: the only safe moment to block on stdin
    /// is when a command has asked for its content.
    pub fn set_piped_input_with(&self, read: impl FnOnce() -> Vec<u8> + 'static) {
        *self.piped_input.borrow_mut() =
            Some(PipedInput::Deferred(Box::new(move |_| Some(read())), None));
    }

    /// [`set_piped_input_with`](Self::set_piped_input_with) for a reader that may find stdin
    /// IDLE: `read` answers `None` when nothing arrived (ledger #1088), and the content-less
    /// `sink` that asked is then sent with NO `content` argument.
    ///
    /// Why not an empty one: an idle descriptor cannot be told from a slow producer
    /// (`slow-command | ikigai -c 'sink …'`), so the reader gives up after a grace period,
    /// and an empty body would silently overwrite whatever the target held. Without
    /// `content`, a sink that requires it refuses (nothing is written) and one where it is
    /// optional (a ledger close's note) proceeds as asked.
    pub fn set_piped_input_polled(&self, read: impl FnOnce() -> Option<Vec<u8>> + 'static) {
        *self.piped_input.borrow_mut() =
            Some(PipedInput::Deferred(Box::new(move |_| read()), None));
    }

    /// [`set_piped_input_polled`](Self::set_piped_input_polled) with a PROBE that answers,
    /// without reading anything, whether stdin is already at its end having offered nothing
    /// (`true`): `/dev/null`, a closed empty pipe, a file read to its end. `false` means it
    /// has bytes waiting, or cannot be told yet (a producer that has not written).
    ///
    /// Ledger #1305. A `source` stage or a `delete` fetches its target's contract only to
    /// learn whether stdin should fill an argument, and a stdin that will never offer a byte
    /// cannot. Without the probe every bare `source` in a scripted `-c` (stdin `/dev/null`,
    /// as a harness or an agent's shell hands it) fetched and CACHED a contract an
    /// interactive session never asks for, so `urn:kernel:cache` listed rows the session did
    /// not make. With it, an empty stdin is no value: no contract is fetched for its sake,
    /// and no stage receives it. A sink still reads it (an empty body, as before).
    ///
    /// Why a probe and not a read: reading would consume the bytes of a `while read` loop
    /// that the stage turns out not to need, and would wait out the idle grace on an
    /// inherited pipe nobody writes (ledger #1088). The probe does neither.
    pub fn set_piped_input_probed(
        &self,
        read: impl FnOnce() -> Option<Vec<u8>> + 'static,
        ended_empty: impl Fn() -> bool + 'static,
    ) {
        self.set_piped_input_probed_for(move |_| read(), ended_empty);
    }

    /// [`set_piped_input_probed`](Self::set_piped_input_probed) whose reader is handed the
    /// NAME of the argument stdin will fill: `content` for a content-less `sink` or `delete`,
    /// and for a `source` stage the one required argument the routing rule chose (`in` for
    /// `urn:fn:toUpper`). A host that gives up on an idle stdin can then tell the user which
    /// argument to name instead of guessing (ledger #2886, the engine half of #2437).
    ///
    /// The reader runs at most once, and only where the request needs the value; the probe
    /// is as in `set_piped_input_probed`.
    pub fn set_piped_input_probed_for(
        &self,
        read: impl FnOnce(&str) -> Option<Vec<u8>> + 'static,
        ended_empty: impl Fn() -> bool + 'static,
    ) {
        *self.piped_input.borrow_mut() = Some(PipedInput::Deferred(
            Box::new(read),
            Some(Box::new(ended_empty)),
        ));
    }

    /// Whether a batch's piped stdin is waiting and may still offer a value (see
    /// [`set_piped_input_probed`](Self::set_piped_input_probed)).
    fn stdin_may_offer(&self) -> bool {
        self.piped_input
            .borrow()
            .as_ref()
            .is_some_and(PipedInput::may_offer)
    }

    /// Provide a one-shot piped-stdin payload for a batch run: a content-less `sink <iri>` then
    /// reads it as `content`. The CLI sets this from a non-TTY stdin so a secret piped in
    /// (`printf %s "$v" | ikigai -c 'sink urn:secret:<name>'`) never lands on the command line.
    pub fn set_piped_input(&self, bytes: Vec<u8>) {
        *self.piped_input.borrow_mut() = Some(PipedInput::Ready(bytes));
    }

    /// Inject the scheduler (as a [`Spawner`]) so `( a ; b )` forks and `..` maps
    /// whose branches are single `source` stages resolve **concurrently** on it.
    /// Without one — or for multi-stage branches — they run sequentially.
    pub fn with_spawner(mut self, spawner: Arc<dyn Spawner>) -> Self {
        self.spawner = Some(spawner);
        self
    }

    /// Enable automatic fan-out width routing: a fork/map wide enough to matter appends
    /// `needs=batchAt<=W` to the requests of targets that declare they read `needs=`, so
    /// a backend can be chosen by the load shape the runtime already knows.
    ///
    /// **Opt-in, and deliberately so** — see the field docs on `width_routing`. The host
    /// decides (`--width-routing on`, or `width-routing = "on"` in the config home);
    /// with it off, the requests this engine issues are byte-identical to the ones it
    /// issued before the feature existed.
    pub fn with_width_routing(mut self, enabled: bool) -> Self {
        self.width_routing = enabled;
        self
    }

    /// The widest fan-out the last evaluated line performed — its nominal width, the
    /// width it actually achieved, and any width hint it applied. `None` when the line
    /// fanned out nowhere.
    ///
    /// This is the observable half of width routing. A routing decision nobody can see
    /// is one nobody can debug, and the *unrouted* number is worth as much: a ten-branch
    /// fork on the default `single` scheduler is one-wide, which is invisible from
    /// outside the process.
    pub fn last_fan_out(&self) -> Option<FanOut> {
        self.fan_out.borrow().clone()
    }

    /// Start a fresh per-line tally: the cache outcomes and the fan-out note both
    /// describe *this* line, so both are cleared together.
    fn reset_line_stats(&self) {
        self.cache.set(CacheStats::default());
        *self.fan_out.borrow_mut() = None;
        self.contract_notes.borrow_mut().clear();
        self.failures.borrow_mut().clear();
    }

    /// Note a resolver error this line hit, for [`Entry::error`].
    pub(crate) fn note_failure(&self, error: &ikigai_core::Error) {
        self.failures.borrow_mut().push(error.clone());
    }

    /// The typed error behind `result`: the last resolver error this line noted whose own
    /// words the failure message carries. A noted error the line recovered from (a probe,
    /// a fallback) is not in the message, so it is not reported.
    fn typed_error(&self, result: &Result<String, String>) -> Option<ikigai_core::Error> {
        let message = result.as_ref().err()?;
        self.failures
            .borrow()
            .iter()
            .rev()
            .find(|error| message.contains(&error.to_string()))
            .cloned()
    }

    /// Wrap an evaluated line as [`Action::Output`], with this line's cache tally and the
    /// typed error behind a failure.
    fn output_entry(&self, input: String, result: Result<String, String>) -> Action {
        Action::Output(Entry {
            input,
            error: self.typed_error(&result),
            result,
            cache: self.cache.get(),
        })
    }

    /// The targets whose argument contract the last evaluated line could NOT read, one per
    /// target, with the reason (ledger #98). Empty when every contract it needed was read,
    /// or none was needed.
    ///
    /// The engine routes a piped or positional value, and recognizes `key=value` words, by
    /// the target's contract (`Meta as=application/json`). When that fetch FAILS — a kernel
    /// with no Meta renderer, a refusal, an answer that is not a JSON description — routing
    /// fails OPEN: the value goes to the conventional `in` and an undeclared `key=value`
    /// stays positional text. That is kept (a kernel without contracts still works), but it
    /// is no longer silent: a front end shows these notes beside the line's answer.
    ///
    /// A target that does not RESOLVE has no contract to read (absent, not unavailable) and
    /// is not noted: the line's own request names that failure.
    pub fn last_contract_notes(&self) -> Vec<ContractNote> {
        self.contract_notes.borrow().clone()
    }

    /// Record that `target`'s contract could not be read, once per target per line.
    fn note_contract_unavailable(&self, target: &Iri, reason: String) {
        let mut notes = self.contract_notes.borrow_mut();
        if notes.iter().all(|note| note.target != target.as_str()) {
            notes.push(ContractNote {
                target: target.as_str().to_string(),
                reason,
            });
        }
    }

    /// Record a fan-out, keeping the widest of the line (ties to the first). A line can
    /// fan out more than once — a map inside a fork — and the widest is the one whose
    /// shape explains the line's cost.
    fn record_fan_out(&self, fan_out: FanOut) {
        let mut slot = self.fan_out.borrow_mut();
        if slot
            .as_ref()
            .is_none_or(|prev| fan_out.nominal > prev.nominal)
        {
            *slot = Some(fan_out);
        }
    }

    /// A construct that fans out but resolves its parts one after another: no spawner,
    /// or a multi-stage branch (which must run in sequence, so a spawned branch is
    /// always a single resolve). Its achievable width is 1 **by definition** — reporting
    /// the branch count here would name a concurrency the run never reaches.
    pub(crate) fn record_sequential_fan_out(&self, nominal: usize) {
        self.record_fan_out(FanOut {
            nominal,
            effective: 1,
            hint: None,
        });
    }

    /// The session's current capability.
    pub fn capability(&self) -> Capability {
        self.capability.borrow().clone()
    }

    /// The session's identity — the authority `cap reset` returns to.
    pub fn identity(&self) -> Capability {
        self.identity.borrow().clone()
    }

    /// The most authority this session can ever regain: what `logout` returns to and
    /// what `login` is clamped to. Root for an engine built with [`new`](Self::new) and
    /// never sealed.
    pub fn floor(&self) -> Capability {
        self.floor.borrow().clone()
    }

    /// Whether the session has been sealed ([`seal`](Self::seal), `cap seal`).
    pub fn is_sealed(&self) -> bool {
        self.sealed.get()
    }

    /// Establish a new session identity, replacing both the identity (the `cap reset`
    /// target) and the current capability. A signed-in session therefore resolves
    /// under — and resets back to — its scoped identity, not the process default. The
    /// browser passkey flow mints a per-client identity this way; the same hook serves
    /// the future CLI browser-handoff. Attenuation (`cap`) and `logout` still apply on
    /// top of it.
    ///
    /// The identity is CLAMPED to the session's [`floor`](Self::floor) — it keeps only
    /// what the floor grants, and root becomes the floor itself. Under a root floor (an
    /// engine built with [`new`](Self::new) and never sealed) that is the identity as
    /// given, exactly as before.
    ///
    /// ★ **A principal survives the clamp only where the floor could act as it** (ledger
    /// #1077): core's clamp keeps the FLOOR's principal, so under a root floor the identity's
    /// name passes (root acts as anyone), under a floor naming alice the session stays alice,
    /// and under an anonymous scoped floor (a sealed hand-off) login cannot ADD a name. The
    /// last is deliberate and is NOT re-minted, though core's design note lists this site:
    /// `login`'s scopes are typed (`login …`, `sink urn:host:login …`), so a re-mint would let
    /// whoever holds a sealed session name itself anyone and pass that name's `acts_as` gates.
    ///
    /// This method is the host's and is not refused by a seal (ledger #3082): it still clamps
    /// to the floor. The typed forms are what a sealed session refuses.
    pub fn login(&self, identity: Capability) {
        let identity = self.floor.borrow().clamp(&identity);
        *self.identity.borrow_mut() = identity.clone();
        *self.capability.borrow_mut() = identity;
    }

    /// Drop the session back to its [`floor`](Self::floor) — the anonymous state before
    /// any `login`. Root for an engine built with [`new`](Self::new) and never sealed;
    /// the scoped identity for one built with [`with_identity`](Self::with_identity); the
    /// sealed floor after `cap seal`. Like [`login`](Self::login), this method is the host's:
    /// a sealed session refuses only the typed forms.
    pub fn logout(&self) {
        self.login(self.floor());
    }

    /// Seal the session at its CURRENT capability: it becomes the [`floor`](Self::floor)
    /// and the identity, so `cap reset`, `logout` and `login` can never rise above it
    /// again, and the typed `login <scope…>` and `logout` are refused from here on, by their
    /// `sink urn:host:…` forms too (ledger #3082). One-way for this engine — a later seal can
    /// only lower the floor further.
    /// This is the hand-off: narrow (`cap …`), then seal, then give the session away.
    pub fn seal(&self) {
        let capability = self.capability();
        *self.floor.borrow_mut() = capability.clone();
        *self.identity.borrow_mut() = capability;
        self.sealed.set(true);
    }

    /// Register a named capability profile — `cap <name>` then attenuates to its
    /// scopes (e.g. `freebusy`); multiple profile names combine their scopes. A host
    /// sets these so the REPL reads friendlier than a bare scope list.
    pub fn define_cap_profile(
        &self,
        name: impl Into<String>,
        scopes: impl IntoIterator<Item = impl Into<String>>,
    ) {
        self.profiles
            .borrow_mut()
            .insert(name.into(), scopes.into_iter().map(Into::into).collect());
    }

    /// Evaluate one input line. The synchronous entry point — a thin
    /// `block_on` over [`eval_async`](Self::eval_async), kept byte-identical for
    /// the native frontends. A browser frontend drives `eval_async` directly
    /// (where `block_on` would deadlock on a JS Promise).
    pub fn eval(&self, line: &str) -> Action {
        block_on(self.eval_async(line))
    }

    /// Evaluate a frontend's background read without treating it as typed input.
    /// This never changes the `:lisp` buffer; the mode commands `:lisp` and
    /// `:end` are ignored. Other commands have the same behavior as [`eval`](Self::eval).
    pub fn eval_background(&self, line: &str) -> Action {
        block_on(self.eval_background_async(line))
    }

    /// Async form of [`eval_background`](Self::eval_background).
    pub async fn eval_background_async(&self, line: &str) -> Action {
        let line = line.trim();
        if matches!(split_first_word(line).0, ":lisp" | ":end") {
            return Action::Noop;
        }
        self.eval_command(line).await
    }

    /// Evaluate an arbitrary Lisp program as one unit — the entry point the TUI's
    /// scratch buffer uses. Unlike [`eval`](Self::eval), which paren-sniffs a single
    /// line, this routes the whole (possibly multi-line) `src` straight to
    /// `urn:lisp:eval` — the SAME seam as the paren-sniff, `:lisp` mode, and `:load` —
    /// so a buffer that opens with a comment or a blank line still evaluates as Lisp.
    /// Returns [`Action::Output`] carrying the result, or [`Action::Noop`] for an empty
    /// program. Synchronous `block_on` over [`eval_lisp_async`](Self::eval_lisp_async),
    /// like `eval`.
    pub fn eval_lisp(&self, src: &str) -> Action {
        block_on(self.eval_lisp_async(src))
    }

    /// The async form of [`eval_lisp`](Self::eval_lisp) — a browser frontend drives
    /// this directly (where `block_on` would deadlock on a JS Promise).
    pub async fn eval_lisp_async(&self, src: &str) -> Action {
        if src.trim().is_empty() {
            return Action::Noop;
        }
        // Each eval starts a fresh cache tally (like `eval_async`), read back into the
        // entry once resolved. Runs under the session capability, so a session lacking
        // `urn:cap:lisp` is denied cleanly by the endpoint.
        self.reset_line_stats();
        let result = self.run_lisp(src).await;
        self.output_entry(src.to_string(), result)
    }

    /// The resources bound in the kernel's space, or `None` if it can't enumerate —
    /// the same list `list` shows. A frontend uses it to discover bound resources
    /// (e.g. the TUI enumerating `urn:runbook:*` to build its demo tabs).
    pub fn entries(&self) -> Option<Vec<ikigai_core::SpaceEntry>> {
        self.resolver.entries()
    }

    /// Evaluate one input line, async-first. The resolving commands `.await`
    /// their helpers so the whole resolution path can be driven without
    /// blocking; the non-resolving commands stay synchronous.
    pub async fn eval_async(&self, line: &str) -> Action {
        let line = line.trim();

        // `:lisp` multi-line mode: while a buffer is open every line accumulates
        // (a blank line submits, another `:lisp` cancels), so this is checked
        // before the empty-line short-circuit below.
        if self.lisp_buffer.borrow().is_some() {
            return self.eval_lisp_mode(line).await;
        }

        self.eval_command(line).await
    }

    async fn eval_command(&self, line: &str) -> Action {
        // A comment (ledger #2485): a line whose first non-blank character is `#`, so a
        // script's shebang and `# @param` lines are comments too. A `#` anywhere else keeps
        // its meaning (`in=#243`).
        if line.is_empty() || crate::script::is_comment(line) {
            return Action::Noop;
        }
        // Each `run` during this line accumulates into `self.cache`; reset it
        // first, then read it back into the entry once the command has resolved.
        self.reset_line_stats();
        let output = |this: &Self, result| this.output_entry(line.to_string(), result);

        // Paren-sniff: a line whose first non-whitespace char is `(` is a Lisp
        // form — route it to `urn:lisp:eval` instead of the verb grammar. Every
        // frontend inherits this because it lives here in the engine.
        if line.starts_with('(') {
            return output(self, self.run_lisp(line).await);
        }

        let (cmd, rest) = split_first_word(line);
        match cmd {
            "quit" | "exit" => Action::Quit,
            "help" | "?" => Action::Help,
            "clear" | "cls" => Action::Clear,
            "list" | "ls" => output(self, self.run_list()),
            "config" => output(self, run_config(rest)),
            "cache" => output(self, self.run_cache(rest).await),
            "cap" => output(self, self.run_cap(rest)),
            "login" => output(self, self.run_login(rest)),
            "logout" => output(self, self.run_logout()),
            "demo" => output(self, self.run_demo(rest).await),
            "history" => output(self, self.run_history(rest).await),
            "trace" => output(self, self.run_trace(rest).await),
            "explain" => output(self, self.run_explain(rest).await),
            "why" => output(self, self.run_why(rest).await),
            "dependents" => output(self, self.run_dependents(rest).await),
            "show" => output(self, self.run_show(rest).await),
            ":lisp" => output(self, self.enter_lisp_mode()),
            ":load" => output(self, self.run_load(rest).await),
            "script" => output(self, self.run_script_command(rest).await),
            "source" | "src" => output(self, self.run_source_command(rest).await),
            "plan" => output(self, self.run_plan(rest).await),
            "execute" => output(self, self.run_stored_plan(rest).await),
            // `run` was this command's name until ledger #104 (it collided with `urn:lisp:run`,
            // which runs a signed program). It still runs the plan for one release, and says so.
            "run" => output(self, renamed_to_execute(self.run_stored_plan(rest).await)),
            "sink" => output(self, self.run_sink(rest).await),
            "bind" => output(self, self.run_bind(rest).await),
            "unbind" => output(self, self.run_unbind(rest).await),
            "delete" | "del" => output(self, self.run_delete(rest).await),
            "exists" => output(self, self.run_exists(rest).await),
            "describe" | "desc" => {
                let (target, ty) = split_first_word(rest);
                let ty = if ty.is_empty() { "text/turtle" } else { ty };
                output(self, self.run_meta(target, ty).await)
            }
            other => output(self, Err(format!("unknown command `{other}` (try `help`)"))),
        }
    }

    /// Parse and run a pipeline. Stages are joined by connectors — `|` passes the
    /// whole output into the next stage, `..` maps the next stage over the
    /// output's newline-separated items — and a stage may be a `( a | b ; c )`
    /// fork that fans the same input to each branch and joins their outputs.
    ///
    /// The spec is parsed by [`parse_spec`], which honours `"…"` quoting so a
    /// literal operator can appear inside an IRI or input. Every leaf is just a
    /// `source`, so routing, the binding-only error, and caching all come from
    /// [`run_source`](Self::run_source).
    async fn run_pipeline_staged(&self, spec: &str) -> Result<Staged, String> {
        self.run_parsed_pipeline(parse_spec(spec)?, true).await
    }

    /// [`run_pipeline_staged`](Self::run_pipeline_staged) over a spec already parsed.
    pub(crate) async fn run_parsed_pipeline(
        &self,
        mut pipeline: Pipeline,
        is_output: bool,
    ) -> Result<Staged, String> {
        let scope = self.as_of_scope(take_as_of(&mut pipeline)?.as_ref())?;
        self.in_scope(
            scope,
            self.run_pipeline_node(&pipeline, None, root_provenance(), is_output),
        )
        .await
    }

    /// The `source` command: [`run_pipeline_staged`](Self::run_pipeline_staged) as text, except that with the
    /// [picture hint](Self::set_picture_hint) on, an `image/*` answer is NAMED rather than
    /// printed (ledger #983: `source urn:diagram:arrangement …` filled the REPL with SVG).
    async fn run_source_command(&self, spec: &str) -> Result<String, String> {
        let staged = self.run_pipeline_staged(spec).await?;
        if self.picture_hint.get() {
            if let Some(media) = staged.media.as_ref() {
                if let Some(hint) = picture_hint(&media.media_type, staged.bytes.len(), spec) {
                    return Ok(hint);
                }
            }
        }
        staged.into_text()
    }

    /// Name a picture instead of printing it: a `source` whose final answer is `image/*` prints
    /// one line (its type, its size, and how to see it) in place of the bytes (ledger #983).
    ///
    /// A FACE decides this, because it is a fact about where the output goes: on for a person
    /// at a terminal, off when the output is piped or redirected, so `ikigai -c 'source …' >
    /// kernel.svg` still writes the picture. Off by default, so every existing caller of the
    /// engine sees the bytes it always did.
    pub fn set_picture_hint(&self, on: bool) {
        self.picture_hint.set(on);
    }

    /// Evaluate an s-expression as Lisp: issue `source urn:lisp:eval` with the
    /// source as its `in` argument. The one seam every Lisp surface routes through
    /// — the paren-sniff, `:lisp` mode, `:load`, and the CLI's `-e`. The eval runs
    /// under the session capability, so a `cap`/`login`-narrowed session that lacks
    /// `urn:cap:lisp` is denied cleanly (a typed `Denied`, surfaced as an error).
    async fn run_lisp(&self, src: &str) -> Result<String, String> {
        let iri = parse_target("urn:lisp:eval")?;
        let request =
            Request::new(Verb::Source, iri).with_arg("in", ArgRef::Inline(src.as_bytes().to_vec()));
        self.run(request).await
    }

    /// `:lisp` — open the multi-line Lisp buffer. Subsequent lines accumulate
    /// (handled by [`eval_lisp_mode`](Self::eval_lisp_mode)) until a blank line
    /// evaluates them as one program.
    fn enter_lisp_mode(&self) -> Result<String, String> {
        *self.lisp_buffer.borrow_mut() = Some(Vec::new());
        Ok("lisp mode — enter forms; a blank line evaluates, `:lisp` cancels".to_string())
    }

    /// Handle a line while the `:lisp` buffer is open: a blank line (or `:end`)
    /// evaluates the accumulated program; a bare `:lisp` cancels; anything else is
    /// appended. Returns the evaluated [`Action`] on submit, else `Noop` (the line
    /// was buffered).
    async fn eval_lisp_mode(&self, line: &str) -> Action {
        if line == ":lisp" {
            *self.lisp_buffer.borrow_mut() = None;
            self.reset_line_stats();
            return Action::Output(Entry {
                input: line.to_string(),
                result: Ok("lisp mode cancelled".to_string()),
                cache: CacheStats::default(),
                error: None,
            });
        }
        if !line.is_empty() && line != ":end" {
            if let Some(buffer) = self.lisp_buffer.borrow_mut().as_mut() {
                buffer.push(line.to_string());
            }
            return Action::Noop;
        }
        // Blank line or `:end`: close the buffer and evaluate what accumulated.
        let program = self.lisp_buffer.borrow_mut().take().unwrap_or_default();
        if program.is_empty() {
            return Action::Noop;
        }
        let src = program.join("\n");
        self.reset_line_stats();
        let result = self.run_lisp(&src).await;
        self.output_entry(src, result)
    }

    /// `:load <uri> [cap=<scope>]` — read a script *resource* through the kernel
    /// and evaluate it as Lisp (sugar over `source <uri>` → `source urn:lisp:eval`).
    /// `cap=<scope>` narrows the session capability for the duration of the load —
    /// for an untrusted external script, so both the read and the eval run under the
    /// reduced authority — then restores it, so the narrowing never leaks into later
    /// commands. `<scope>` accepts a registered profile name or a comma-separated
    /// scope list (with the same `net-<host>` shorthand as `cap`).
    async fn run_load(&self, rest: &str) -> Result<String, String> {
        let rest = rest.trim();
        let mut uri: Option<&str> = None;
        let mut cap: Option<&str> = None;
        for word in rest.split_whitespace() {
            match word.split_once('=') {
                Some(("cap", scope)) => cap = Some(scope),
                _ if uri.is_none() => uri = Some(word),
                _ => {
                    return Err(format!(
                        "unexpected token `{word}` (usage: `:load <uri> [cap=<scope>]`)"
                    ))
                }
            }
        }
        let uri = uri.ok_or("usage: `:load <uri> [cap=<scope>]`")?;
        let iri = parse_target(uri)?;

        // Narrow just for this load, if asked, saving the prior capability to restore.
        // A bad scope word is refused before anything narrows (ledger #105).
        let scopes = cap
            .map(|scope| self.cap_scopes(scope.split(',')))
            .transpose()?;
        let saved = scopes.map(|scopes| {
            let prev = self.capability.borrow().clone();
            let narrowed = self.capability.borrow().attenuate(scopes);
            *self.capability.borrow_mut() = narrowed;
            prev
        });

        // Read the script through the kernel, then evaluate it — both under the
        // (possibly narrowed) session capability.
        let outcome = async {
            let script = self.run_internal(Request::new(Verb::Source, iri)).await?;
            self.run_lisp(&script).await
        }
        .await;

        if let Some(prev) = saved {
            *self.capability.borrow_mut() = prev;
        }
        outcome
    }

    /// Run a parsed pipeline. `incoming` is the value flowing in from an enclosing
    /// connector or fork — `None` at the top level, where the first stage takes
    /// its literal input from the command line instead.
    fn run_pipeline_node<'a>(
        &'a self,
        pipeline: &'a Pipeline,
        incoming: Option<&'a [u8]>,
        prov: Provenance,
        is_output: bool,
    ) -> Pin<Box<dyn Future<Output = Result<Staged, String>> + 'a>> {
        Box::pin(async move {
            let mut rest = pipeline.rest.iter().peekable();
            let mut flow = match self
                .pipe_by_reference(pipeline, incoming, is_output && pipeline.rest.len() == 1)
                .await?
            {
                // The first two stages ran as one request: carry on after the second.
                Some(staged) => {
                    rest.next();
                    Flow::Staged(staged)
                }
                None if hands_on_a_body(rest.peek().copied()) => {
                    self.run_node_body(&pipeline.first, incoming, prov).await?
                }
                None => Flow::Staged(
                    self.run_node(
                        &pipeline.first,
                        incoming,
                        prov,
                        is_output && pipeline.rest.is_empty(),
                    )
                    .await?,
                ),
            };
            while let Some(step) = rest.next() {
                // Each `|` hands the prior stage's provenance down as the next stage's
                // upstream, so cacheability flows along the pipe; `..` does the same per
                // mapped item.
                let body_out = hands_on_a_body(rest.peek().copied());
                let step_output = is_output && rest.peek().is_none();
                flow = match (step.connector, flow) {
                    (Connector::Pipe, Flow::Staged(staged)) if body_out => {
                        self.run_node_body(&step.node, Some(&staged.bytes), staged.provenance())
                            .await?
                    }
                    (Connector::Pipe, Flow::Staged(staged)) => Flow::Staged(
                        self.run_node(
                            &step.node,
                            Some(&staged.bytes),
                            staged.provenance(),
                            step_output,
                        )
                        .await?,
                    ),
                    (Connector::Pipe, Flow::Piped(piped)) => {
                        self.run_attached(&step.node, piped, body_out, step_output)
                            .await?
                    }
                    (Connector::Map, Flow::Staged(staged)) => {
                        Flow::Staged(self.run_map(&step.node, &staged, step_output).await?)
                    }
                    (Connector::Map, Flow::Piped(_)) => {
                        unreachable!("a stage feeding `..` answers collected bytes")
                    }
                };
            }
            match flow {
                Flow::Staged(staged) => Ok(staged),
                Flow::Piped(_) => unreachable!("a line's last stage answers collected bytes"),
            }
        })
    }

    /// Issue a one-request stage (a `source` or `sink` leaf) fed `incoming`, answering its
    /// body as the endpoint produced it, so the stage after it can be handed the body
    /// (ledger #2286). A fork joins several answers, so it answers them collected.
    async fn run_node_body(
        &self,
        node: &Node,
        incoming: Option<&[u8]>,
        prov: Provenance,
    ) -> Result<Flow, String> {
        let request = match node {
            Node::Source(words) => {
                let (target, args) = words.split_first().ok_or("expected an IRI")?;
                self.source_request(target, args, incoming).await?
            }
            Node::Sink(words) => {
                let (target, args) = words.split_first().ok_or("`sink` needs a target IRI")?;
                self.sink_request(target, args, incoming).await?
            }
            Node::Fork(_) => {
                return Ok(Flow::Staged(
                    self.run_node(node, incoming, prov, false).await?,
                ))
            }
        };
        self.issue_stage_for(request, prov, None, true, false).await
    }

    /// Run `node` with the previous stage's body `piped` as the value the pipe fills
    /// (ledger #2286): ATTACHED to the request as that argument (`content` for a `sink`,
    /// the routed argument for a `source`), so a stage that declares it
    /// [`reads_body`](ikigai_core::ArgSpec::reads_body) reads the upstream as it comes and
    /// one that does not is handed it collected by the kernel, under the run's byte budget.
    ///
    /// A body that is already a buffer goes by value, exactly as before: nothing would be
    /// gained by attaching it, and a by-value request keeps its cache entry. `body_out`
    /// answers this stage's own body for the stage after it; otherwise the answer is
    /// collected under the run's byte budget (`OverBudget` past it, never shorter).
    async fn run_attached(
        &self,
        node: &Node,
        piped: Piped,
        body_out: bool,
        is_output: bool,
    ) -> Result<Flow, String> {
        let prov = piped.provenance();
        let body = match piped.body {
            Body::Bytes(bytes) => {
                return if body_out {
                    self.run_node_body(node, Some(&bytes), prov).await
                } else {
                    Ok(Flow::Staged(
                        self.run_node(node, Some(&bytes), prov, is_output).await?,
                    ))
                };
            }
            body => body,
        };
        let (request, name) = match node {
            Node::Source(words) => {
                let (target, args) = words.split_first().ok_or("expected an IRI")?;
                let (request, routed) = self.source_request_routed(target, args, Some(&[])).await?;
                (request, routed)
            }
            Node::Sink(words) => {
                let (target, args) = words.split_first().ok_or("`sink` needs a target IRI")?;
                (
                    self.sink_request(target, args, Some(&[])).await?,
                    Some("content".to_string()),
                )
            }
            Node::Fork(_) => unreachable!("a stage feeding a fork answers collected bytes"),
        };
        let name = name.ok_or("the piped value has no argument to fill")?;
        let mut request = request;
        // The empty placeholder the pipe's routing left: the body takes its place.
        request.args.remove(&name);
        self.issue_stage_for(request, prov, Some((name, body)), body_out, is_output)
            .await
    }

    /// [`run_repr`](Self::run_repr) for a pipe stage: `attach` hands it a body as one named
    /// argument, and `body_out` answers its body unread ([`Flow::Piped`]) instead of
    /// collected under the run's byte budget ([`Flow::Staged`]). A stored plan's piped
    /// steps are issued through it too (the session as a plan host, in `plan.rs`).
    #[cfg(feature = "plan-reader")]
    pub(crate) async fn issue_stage(
        &self,
        request: Request,
        prov: Provenance,
        attach: Option<(String, Body)>,
        body_out: bool,
    ) -> Result<Flow, String> {
        self.issue_stage_for(request.into(), prov, attach, body_out, false)
            .await
    }

    async fn issue_stage_for(
        &self,
        request: RoutedRequest,
        prov: Provenance,
        attach: Option<(String, Body)>,
        body_out: bool,
        is_output: bool,
    ) -> Result<Flow, String> {
        let request = self.prepare_request(request, is_output).await;
        let capability = self.capability.borrow().clone();
        let shape = RequestShape::of(&request);
        let scope = self.line_scope();
        let answer = if body_out {
            self.resolver
                .issue_body_attached_in(request, &capability, Some(prov), scope, attach)
                .await
                .map(|(representation, status)| (Flow::Piped(Piped::from(representation)), status))
        } else {
            self.resolver
                .issue_attached_in(request, &capability, Some(prov), scope, attach)
                .await
                .map(|(representation, status)| {
                    (Flow::Staged(Staged::from(representation)), status)
                })
        };
        let (flow, status) = match answer {
            Ok(answer) => answer,
            Err(e) => return Err(self.explain_failure(&shape, &e).await),
        };
        let mut stats = self.cache.get();
        stats.record(status);
        self.cache.set(stats);
        Ok(flow)
    }

    /// `source <iri> | <stage> …` with the upstream handed on **by reference** (ledger #2286),
    /// when the second stage reads its `content` as a body: it is issued with
    /// `content=<iri>` and reads the upstream's body through `content_body` as far as it
    /// wants, so a one-shot producer is polled only that far and nothing is collected
    /// between the two. `None` leaves the line to the by-value pipe, which every other line
    /// keeps.
    ///
    /// Taken only where the two are the same resolution, so the answer is the by-value
    /// pipe's:
    ///
    /// - The upstream is a bare `source <iri>` at the top of the line: no argument, nothing
    ///   piped in, and no batch stdin that could become its value (the `-c` stdin rules
    ///   stay as they were). A request with arguments has no name to refer to it by.
    /// - The stage declares itself an **incremental transreptor**
    ///   ([`Transreption::incremental`](ikigai_core::Transreption::incremental)), core's one
    ///   declared promise that an endpoint reads `content` with `content_body` rather than
    ///   as inline bytes (a stage that reads `inline_arg` would refuse a reference), and the
    ///   pipe routes to `content`.
    ///
    /// The kernel records the reference as the stage's dependency, so its cacheability is
    /// no greater than the upstream's, as the by-value pipe's folded provenance made it;
    /// the read is a sub-request under the session capability, in the line's chain.
    async fn pipe_by_reference(
        &self,
        pipeline: &Pipeline,
        incoming: Option<&[u8]>,
        is_output: bool,
    ) -> Result<Option<Staged>, String> {
        if incoming.is_some() || self.stdin_may_offer() {
            return Ok(None);
        }
        let (Node::Source(first), Some(step)) = (&pipeline.first, pipeline.rest.first()) else {
            return Ok(None);
        };
        let ([upstream], Connector::Pipe, Node::Source(words)) =
            (first.as_slice(), step.connector, &step.node)
        else {
            return Ok(None);
        };
        let Some((target, args)) = words.split_first() else {
            return Ok(None);
        };
        // A bad name is reported by the by-value path, in the words it always used.
        let (Ok(upstream), Ok(iri)) = (parse_target(upstream), parse_target(target)) else {
            return Ok(None);
        };
        // Without the note `describe_struct` records: a contract this probe could not read
        // is noted by the by-value path that then routes without it, exactly as before.
        let description = self.fetch_contract(&iri).await.ok();
        let incremental = description
            .as_ref()
            .and_then(|description| description.transreption().map(|t| t.is_incremental()))
            .unwrap_or(false);
        if !incremental || args.iter().any(|arg| arg.starts_with("content=")) {
            return Ok(None);
        }
        // Route as the by-value pipe would, with an empty placeholder for the piped value:
        // when it lands on `content`, the upstream's name takes its place.
        let mut request = self
            .source_request_routed_using(target, args, Some(&[]), description)
            .await?
            .0;
        if !matches!(request.args.get("content"), Some(ArgRef::Inline(value)) if value.is_empty()) {
            return Ok(None);
        }
        request.request = request
            .request
            .with_arg("content", ArgRef::Reference(upstream));
        self.run_staged_for(request, Some(root_provenance()), is_output)
            .await
            .map(Some)
    }

    /// Run one stage. A `Source` is a `source` request; a `Fork` fans `incoming`
    /// to every branch and joins their outputs with newlines (the same list
    /// convention `..` reads).
    fn run_node<'a>(
        &'a self,
        node: &'a Node,
        incoming: Option<&'a [u8]>,
        prov: Provenance,
        is_output: bool,
    ) -> Pin<Box<dyn Future<Output = Result<Staged, String>> + 'a>> {
        Box::pin(async move {
            match node {
                Node::Source(words) => {
                    let (target, args) = words.split_first().ok_or("expected an IRI")?;
                    self.run_source(target, args, incoming, prov, is_output)
                        .await
                }
                Node::Sink(words) => {
                    let (target, args) = words.split_first().ok_or("`sink` needs a target IRI")?;
                    let request = self.sink_request(target, args, incoming).await?;
                    self.run_staged_for(request, Some(prov), is_output).await
                }
                Node::Fork(branches) => {
                    // Concurrent path: when every branch is a lone `source` stage and a
                    // scheduler is injected, resolve them on it in parallel.
                    if let Some(spawner) = &self.spawner {
                        if let Some(branch_words) = single_source_branches(branches) {
                            let mut requests = Vec::with_capacity(branch_words.len());
                            for words in &branch_words {
                                let (target, args) =
                                    words.split_first().ok_or("expected an IRI")?;
                                requests.push(self.source_request(target, args, incoming).await?);
                            }
                            let outputs = self
                                .run_parallel(spawner, requests, prov.clone(), is_output)
                                .await?;
                            return Ok(combine_outputs(outputs));
                        }
                    }
                    // No spawner, or a multi-stage branch: the branches run one after
                    // another, so this fork is one-wide however many branches it has.
                    self.record_sequential_fan_out(branches.len());
                    let mut outputs = Vec::with_capacity(branches.len());
                    for branch in branches {
                        outputs.push(
                            self.run_pipeline_node(branch, incoming, prov.clone(), is_output)
                                .await?,
                        );
                    }
                    Ok(combine_outputs(outputs))
                }
            }
        })
    }

    /// Map a stage over the newline-separated items of `value`: run the node once
    /// per item (feeding the item in) and rejoin the outputs with newlines. This
    /// is the list convention used across the kernel (e.g. `reverseList`), so `..`
    /// threads a list through a per-item transform. A final newline terminates the
    /// last item; interior blank items are preserved, and empty input has no items.
    /// An error on any item aborts.
    fn run_map<'a>(
        &'a self,
        node: &'a Node,
        value: &'a Staged,
        is_output: bool,
    ) -> Pin<Box<dyn Future<Output = Result<Staged, String>> + 'a>> {
        Box::pin(async move {
            // `..` is the one connector that must read the piped value: it splits on
            // newlines, a textual convention. A binary upstream can't be item-mapped —
            // say which operator demanded text (a plain `|` would have passed it through).
            let text = std::str::from_utf8(&value.bytes).map_err(|_| {
                "`..` maps over newline-separated text items, but the piped value is not \
                 UTF-8 text — use a plain `|` to pass the bytes through whole"
                    .to_string()
            })?;
            // Each item travels inline in its request, so its bytes identify its cache
            // entry. Only the join depends on the whole list (ledger #2665).
            let prov = value.provenance();
            // Concurrent path: mapping a single `source` over each item — resolve the
            // items on the injected scheduler in parallel.
            if let (Node::Source(words), Some(spawner)) = (node, &self.spawner) {
                let (target, args) = words.split_first().ok_or("expected an IRI")?;
                let mut requests = Vec::new();
                for item in text.split_terminator('\n') {
                    requests.push(
                        self.source_request(target, args, Some(item.as_bytes()))
                            .await?,
                    );
                }
                let outputs = self
                    .run_parallel(spawner, requests, root_provenance(), is_output)
                    .await?;
                return Ok(combine_outputs(outputs).depending_on(prov));
            }
            // Sequential per-item mapping (no spawner, or a stage that isn't a lone
            // `source`): one item at a time, so the achieved width is 1.
            self.record_sequential_fan_out(text.split_terminator('\n').count());
            let mut outputs = Vec::new();
            for item in text.split_terminator('\n') {
                outputs.push(
                    self.run_node(node, Some(item.as_bytes()), root_provenance(), is_output)
                        .await?,
                );
            }
            Ok(combine_outputs(outputs).depending_on(prov))
        })
    }

    /// Resolve `requests` concurrently on `spawner` and return their text outputs in
    /// order, recording each cache outcome (so the batch summary reflects them).
    /// Each resolve is spawned (`issue_as_async`, which *parks* rather than blocking
    /// a worker) and joined under a local `block_on` on this thread — which is the
    /// REPL thread, not a pool worker, so there's no nesting and no deadlock with the
    /// kernel's own fan-out. Only used for single-`source` branches/items, so a
    /// spawned task never itself re-enters this `block_on`.
    async fn run_parallel(
        &self,
        spawner: &Arc<dyn Spawner>,
        requests: Vec<RoutedRequest>,
        prov: Provenance,
        is_output: bool,
    ) -> Result<Vec<Staged>, String> {
        // The branch error stays TYPED across the join: the near-name suggestion needs the
        // catalog, and reading it can be a blocking round-trip on a remote resolver — which
        // must not happen on a spawned worker. Stringify on this thread, after the join.
        type Slot = Arc<Mutex<Option<Result<(Representation, CacheStatus), ikigai_core::Error>>>>;
        let capability = self.capability.borrow().clone();
        // Every branch resolves in the line's chain — a fork under `as-of=` or in a host's
        // scope is in it too.
        let scope = self.line_scope();
        // The width this fan-out will actually reach: the request count bounded by how
        // many tasks the spawner carries at once, with an unknown width read as 1. The
        // default `single` scheduler answers 1 however many branches there are, and that
        // is the number worth acting on — routing a serialized run to a batching backend
        // is measurably ~1.8x SLOWER, so widening on ignorance is the one unsafe guess.
        let nominal = requests.len();
        let effective = fanout::effective_width(nominal, spawner.width());
        let mut prepared = Vec::with_capacity(requests.len());
        for request in requests {
            prepared.push(self.prepare_request(request, is_output).await);
        }
        let requests = prepared;
        let hints = self.width_hints(effective, &requests).await;
        self.record_fan_out(FanOut {
            nominal,
            effective,
            // One note per fan-out: the term applied, if any request took one. A fork
            // whose branches hit different targets can in principle have some hinted and
            // some not; the note names the term, not the branch list.
            hint: hints.iter().find_map(Clone::clone),
        });
        let slots: Vec<Slot> = requests
            .iter()
            .map(|_| Arc::new(Mutex::new(None)))
            .collect();
        // What a failed branch's argument help reads the contract with, kept before the
        // requests move into their branches (and before any width hint joins them).
        let shapes: Vec<RequestShape> = requests.iter().map(RequestShape::of).collect();
        let joins: Vec<BoxFuture<()>> = requests
            .into_iter()
            .zip(hints)
            .zip(&slots)
            .map(|((request, hint), slot)| {
                let resolver = Arc::clone(&self.resolver);
                let capability = capability.clone();
                let prov = prov.clone();
                let scope = scope.clone();
                let slot = Arc::clone(slot);
                // `needs=` is a HARD filter and a no-match is a LOUD error, so an
                // automatic term nothing satisfies must not break a pipeline that would
                // have worked. Keep the un-hinted request to retry with.
                let fallback = hint.as_ref().map(|_| request.clone());
                let request = match &hint {
                    Some(term) => {
                        request.with_arg("needs", ArgRef::Inline(term.as_bytes().to_vec()))
                    }
                    None => request,
                };
                let branch = async move {
                    // Each fanned-out branch/item inherits the same upstream provenance.
                    let mut result = resolver
                        .issue_as_async_in(request, &capability, Some(prov.clone()), scope.clone())
                        .await;
                    if let (Err(error), Some(term), Some(fallback)) = (&result, &hint, fallback) {
                        if fanout::is_hint_no_match(&error.to_string(), term) {
                            // Nothing declares a crossover at or below this width. Ask
                            // for what the caller actually asked for.
                            result = resolver
                                .issue_as_async_in(fallback, &capability, Some(prov), scope)
                                .await;
                        }
                    }
                    result
                };
                spawner.spawn(Box::pin(async move {
                    // A branch that PANICS (an endpoint bug) is that branch's error, not
                    // the whole invocation's panic (ledger #85): an inline spawner would
                    // unwind through the join, and a pool's handle resumes the unwind
                    // when joined. Caught here, inside the task, the slot always fills.
                    let result = AssertUnwindSafe(branch)
                        .catch_unwind()
                        .await
                        .unwrap_or_else(|panic| {
                            Err(ikigai_core::Error::Endpoint(format!(
                                "the branch panicked: {}",
                                panic_message(panic.as_ref())
                            )))
                        });
                    *slot.lock().unwrap_or_else(|p| p.into_inner()) = Some(result);
                }))
            })
            .collect();
        join_all(joins).await;

        let mut outputs = Vec::with_capacity(slots.len());
        let mut stats = self.cache.get();
        for (at, slot) in slots.into_iter().enumerate() {
            // A slot is only ever written whole, so a poisoned lock still holds a whole
            // value; an EMPTY slot means the spawner never ran the branch at all.
            let filled = slot.lock().unwrap_or_else(|p| p.into_inner()).take();
            let result = filled.ok_or_else(|| {
                format!(
                    "branch {} of the fan-out never ran: the spawner returned without \
                     running it",
                    at + 1
                )
            })?;
            let (representation, status) = match result {
                Ok(answer) => answer,
                Err(e) => return Err(self.explain_failure(&shapes[at], &e).await),
            };
            stats.record(status);
            outputs.push(Staged::from(representation));
        }
        self.cache.set(stats);
        Ok(outputs)
    }

    /// The width hint each request of a fan-out should carry, in request order.
    ///
    /// ★ **This is where the cache is protected.** A width argument added to every
    /// fanned-out request would enter request identity — the kernel caches on request id
    /// plus capability fingerprint — and the same resource resolved inside a 3-wide map
    /// and a 10-wide map would become two entries: a miss manufactured out of nothing,
    /// on every cacheable endpoint reached through `..` or a fork. So the hint is offered
    /// only where it is *read*, which the target's own self-description says: an
    /// **optional** `needs` argument. Everything else is left exactly as it was.
    ///
    /// The contract lookup is a `Meta` request, so it costs something — which is why it
    /// happens only when the switch is on, only above width 1, only for a request that
    /// isn't already explicitly routed, and only once per distinct target of the fan-out
    /// (a `..` map has one target for all its items).
    async fn width_hints(&self, effective: usize, requests: &[Request]) -> Vec<Option<String>> {
        if !self.width_routing || effective < 2 {
            return vec![None; requests.len()];
        }
        let mut contracts: HashMap<String, Option<Description>> = HashMap::new();
        let mut hints = Vec::with_capacity(requests.len());
        for request in requests {
            if fanout::explicitly_routed(request) {
                hints.push(None);
                continue;
            }
            let target = request.target.as_str().to_string();
            if !contracts.contains_key(&target) {
                let description = self.describe_struct(&request.target).await;
                contracts.insert(target.clone(), description);
            }
            hints.push(fanout::hint_for(
                true,
                effective,
                request,
                contracts[&target].as_ref(),
            ));
        }
        hints
    }

    /// `SOURCE` a resource, folding the upstream pipe `prov` into its cacheability,
    /// and return the stage's bytes + its own provenance for the next stage.
    async fn run_source(
        &self,
        target: &str,
        args: &[Word],
        incoming: Option<&[u8]>,
        prov: Provenance,
        is_output: bool,
    ) -> Result<Staged, String> {
        let request = self.source_request(target, args, incoming).await?;
        self.run_staged_for(request, Some(prov), is_output).await
    }

    /// `sink` command: write a representation *into* a resource — the write half
    /// of the REPL. `sink <iri> [key=value …] <content>` issues a `Sink` under the
    /// session capability (so a `cap`-narrowed session is refused by a gated
    /// endpoint exactly as a read is) and shows the endpoint's reply.
    ///
    /// ⚠ `sink <iri>` with nothing after the target sends `content=""`: present and empty,
    /// not absent. Only a batch's idle stdin sends no `content` at all
    /// ([`set_piped_input_polled`](Self::set_piped_input_polled)), and only to the one sink
    /// that took it. A caller issuing the `Request` itself may leave `content` out, so an
    /// endpoint that tells the two apart answers the REPL differently from a direct call.
    /// A Sink endpoint should treat blank content as a missing argument when that is what it
    /// means. This is the REPL's settled behavior, which modules rely on, and
    /// `a_sink_with_nothing_after_its_target_delivers_empty_content` pins it.
    async fn run_sink(&self, rest: &str) -> Result<String, String> {
        // `urn:host:login` / `urn:host:logout` are session operations, not kernel
        // resources — the engine owns the session capability, so it handles them here
        // (like `urn:kernel:*` is handled by the kernel before its space). That makes
        // login/logout addressable as resources IN THE ENGINE'S GRAMMAR: `sink
        // urn:host:login <scope…>` works whatever this engine drives (an embedded kernel,
        // an IPC or QUIC mount) because it never reaches the resolver at all. It is NOT a
        // wire operation (ledger #1154): no transport in this workspace has a session layer
        // that intercepts it, so a Sink of `urn:host:login` sent over a socket by anything
        // but an engine reaches the server's kernel, which binds no such name, and is
        // refused as unresolved. The authority a remote session gets is its door's clamp.
        let (target, content) = split_first_word(rest);
        match target {
            "urn:host:login" => return self.run_login(content),
            "urn:host:logout" => return self.run_logout(),
            _ => {}
        }
        self.run(self.write_request(Verb::Sink, rest).await?).await
    }

    /// `login [scope…]` / `sink urn:host:login <scope…>` — establish a session
    /// **identity** from a minted capability (the `scope`s). Unlike `cap` (which only
    /// narrows the current capability), this sets the identity floor `cap reset`
    /// returns to. The scopes ARE the minted authority; *who* computes them is the
    /// auth scheme (the browser's passkey flow, a QUIC server's client cert, …) — so
    /// login is auth-scheme-agnostic. Bare `login` reports the current identity.
    ///
    /// The minted identity is clamped to the session's [`floor`](Self::floor), and a
    /// scope the floor does not grant is NAMED in the reply rather than dropped silently.
    /// Under a root floor nothing is dropped and the reply is unchanged.
    ///
    /// A sealed session refuses it (ledger #3082), since it could only narrow what the host
    /// fixed. Bare `login` changes nothing, so it still reports.
    fn run_login(&self, rest: &str) -> Result<String, String> {
        let rest = rest.trim();
        if rest.is_empty() {
            return Ok(self.describe_capability());
        }
        self.refuse_if_sealed("login")?;
        let scopes: Vec<String> = rest.split_whitespace().map(expand_cap_shorthand).collect();
        self.login(Capability::root().attenuate(scopes.clone()));
        let granted = self.identity();
        let refused: Vec<String> = scopes
            .into_iter()
            .filter(|scope| !granted.allows(scope))
            .collect();
        let refused = if refused.is_empty() {
            String::new()
        } else {
            format!(" — not granted, above the floor: {}", refused.join(", "))
        };
        Ok(format!(
            "logged in — {}{refused}",
            self.describe_capability()
        ))
    }

    /// `logout` / `sink urn:host:logout` — drop the session back to its
    /// [`floor`](Self::floor): root for a fresh unsealed session (the state before any
    /// `login`), the starting identity of a scoped one. A sealed session refuses it (ledger
    /// #3082).
    fn run_logout(&self) -> Result<String, String> {
        self.refuse_if_sealed("logout")?;
        self.logout();
        Ok(format!("logged out — {}", self.describe_capability()))
    }

    /// The refusal of a typed session operation, `word`, once the session is sealed.
    fn refuse_if_sealed(&self, word: &str) -> Result<(), String> {
        if self.sealed.get() {
            return Err(format!(
                "this session is sealed, so {word} is refused: its authority was fixed by the host"
            ));
        }
        Ok(())
    }

    /// `delete` command: remove a resource (the `Delete` verb). Same
    /// `delete <iri> [key=value …]` shape as `sink`, capability-gated identically.
    async fn run_delete(&self, rest: &str) -> Result<String, String> {
        self.run(self.write_request(Verb::Delete, rest).await?)
            .await
    }

    /// `exists <iri> [key=value …]` — issue the `Exists` verb (ledger #1069) and show the
    /// endpoint's answer (by convention `true`/`false`). Arguments route exactly as `source`'s
    /// do, against the target's declared contract, and `as-of=` works as it does there; a
    /// pipeline is refused, since the question is about ONE resource. Every other face already
    /// spoke the verb (MCP's `…__exists` tools, `explain <iri> exists`, plans); this is the
    /// REPL's spelling of it.
    async fn run_exists(&self, spec: &str) -> Result<String, String> {
        let (words, scope) = self.single_stage(spec, "exists")?;
        self.in_scope(scope, async {
            let (target, args) = words.split_first().ok_or("expected an IRI")?;
            let mut request = self.source_request(target, args, None).await?;
            request.verb = Verb::Exists;
            self.run(request).await
        })
        .await
    }

    /// Build a write [`Request`] (`Sink`/`Delete`) for `sink`/`delete`.
    ///
    /// Route leading `key=value` words as named arguments when declared or when
    /// the target accepts arbitrary names. On Sink, a readable contract also allows
    /// `content=` to name the body. A closed contract refuses any other undeclared
    /// leading argument name. Delete leaves unknown words in the verbatim remainder.
    ///
    /// The remainder supplies the body, preserving whitespace and quotes except that
    /// Sink unquotes a single quoted token ([`unquote_whole`]). A remainder alongside
    /// `content=` would give two bodies and is refused. Only a write without a body
    /// can take piped input, and Delete must declare `content` to do so. With an
    /// empty remainder, Delete omits `content` unless named or supplied by nonempty stdin.
    async fn write_request(&self, verb: Verb, rest: &str) -> Result<RoutedRequest, String> {
        let (target, mut tail) = split_first_word(rest);
        if target.is_empty() {
            return Err(format!(
                "usage: {} <iri> [key=value …] <content>",
                if verb == Verb::Delete {
                    "delete"
                } else {
                    "sink"
                }
            ));
        }
        let iri = parse_target(target)?;

        // Only look up the argument contract if a leading word could be a named
        // argument — a bare content write (the common case) skips it — or a `delete`
        // might take the batch's piped stdin, which only a Delete that DECLARES `content`
        // does (see `delete_takes_content`).
        let stdin_for_delete = verb == Verb::Delete && self.stdin_may_offer();
        let needs_contract = split_first_word(tail).0.contains('=') || stdin_for_delete;
        let description = if needs_contract {
            self.describe_struct(&iri).await
        } else {
            None
        };
        let declared = declared_arguments(description.as_ref());
        // On an OPEN argument set every leading `key=value` word is named (ledger #1547).
        let open = takes_open_arguments(description.as_ref(), verb);

        let mut request = Request::new(verb, iri.clone());
        let mut content_named = false;
        let mut words: Vec<(&str, String)> = Vec::new();
        // Writes give `as=` no special meaning. Sink always sends its body as
        // `content`, even when the readable contract omits that name.
        let sink_contract = verb == Verb::Sink && description.is_some();
        let is_named = |key: &str| {
            open || (sink_contract && key == "content") || declared.iter().any(|name| name == key)
        };
        while let Some((key, value, after)) = take_named_arg_where(tail, is_named) {
            words.push((key, value));
            tail = after;
        }
        if sink_contract && !open {
            let word = split_first_word(tail).0;
            if let Some((key, _)) = word.split_once('=') {
                if looks_like_argument_name(key) && !is_named(key) {
                    let word = take_named_arg_where(tail, |_| true)
                        .map(|(_, _, after)| tail[..tail.len() - after.len()].trim_end())
                        .unwrap_or(word);
                    return Err(undeclared_argument_with_fill(
                        iri.as_str(),
                        &declared,
                        key,
                        word,
                        Some("content"),
                    ));
                }
            }
        }
        // A list argument's repeats join; any other repeat is refused (ledger #387, #1547).
        let pairs: Vec<(&str, &str)> = words.iter().map(|(k, v)| (*k, v.as_str())).collect();
        for (key, value) in join_named(description.as_ref(), verb, &pairs)? {
            content_named |= key == "content";
            request = request.with_arg(key, ArgRef::Inline(value.into_bytes()));
        }
        // `content=` names the body explicitly — and `with_arg` is LAST-WINS, so the
        // remainder fallback below must not run or it overwrites the named value with the
        // empty remainder. That was silent: most sinks accept an empty body as a legal
        // no-op (an empty SPARQL update reports success), so the write simply did nothing
        // while `urn:kernel:actions` went on advertising `content` as a named argument.
        // A remainder *alongside* `content=` is two bodies with no rule for choosing
        // between them, so refuse rather than pick one and drop the other.
        if content_named {
            if !tail.is_empty() {
                return Err(format!(
                    "`{}` was given content twice — named `content=` and the trailing \
                     `{tail}`; use one or the other",
                    iri.as_str()
                ));
            }
            return Ok(RoutedRequest {
                request,
                contract: needs_contract.then_some(description),
            });
        }
        // The verbatim remainder is the content. When a `sink` carries none, a one-shot piped
        // stdin payload feeds it instead — so a value (e.g. a secret) can be piped in without
        // ever appearing on the command line. A content-less `sink` still sends `content`,
        // empty (see `run_sink`); a delete without a value omits it.
        let content = if tail.is_empty() && verb == Verb::Sink {
            // Take FIRST, then read: a deferred reader may block, and holding the
            // RefCell borrow across that is a deadlock waiting to happen.
            let piped = self.piped_input.borrow_mut().take();
            match piped.map(|piped| piped.read("content")) {
                Some(Some(bytes)) => bytes,
                // An idle stdin: no content at all (see `set_piped_input_polled`).
                Some(None) => {
                    return Ok(RoutedRequest {
                        request,
                        contract: needs_contract.then_some(description),
                    })
                }
                None => Vec::new(),
            }
        } else if tail.is_empty() && stdin_for_delete && delete_takes_content(description.as_ref())
        {
            // ledger #1230: a batch's piped stdin is a content-less `delete`'s content too,
            // when its contract declares `content` (the ledger's claim DELETE takes a release
            // note there). Narrower than the sink rule on purpose: a delete with no use for a
            // body never reads stdin, so `ikigai -c 'delete …'` on an inherited, idle pipe
            // costs nothing (the ledger #1088 hazard).
            let piped = self.piped_input.borrow_mut().take();
            match piped.and_then(|piped| piped.read("content")) {
                Some(bytes) if !bytes.is_empty() => bytes,
                _ => {
                    return Ok(RoutedRequest {
                        request,
                        contract: needs_contract.then_some(description),
                    });
                }
            }
        } else if tail.is_empty() && verb == Verb::Delete {
            return Ok(RoutedRequest {
                request,
                contract: needs_contract.then_some(description),
            });
        } else if verb == Verb::Sink {
            // The NARROW quote rule (ledger #1069): a remainder that is one quoted token is
            // unquoted exactly as `content="…"` is; anything else is verbatim.
            match unquote_whole(tail) {
                Some(unquoted) => unquoted.into_bytes(),
                None => tail.as_bytes().to_vec(),
            }
        } else {
            tail.as_bytes().to_vec()
        };
        Ok(RoutedRequest {
            request: request.with_arg("content", ArgRef::Inline(content)),
            contract: needs_contract.then_some(description),
        })
    }

    /// Build the `Source` [`Request`] for a stage without issuing it — shared by
    /// `source` (which then runs it) and `cache` (which probes it). `args` are
    /// the stage's words after the IRI; a word `key=value` is a named argument
    /// when `key` is a declared argument of the target (discovered from its
    /// self-description). A `key=value` whose key reads as a name but is not declared is
    /// refused (ledger #2502); any other word is positional text. The positional text —
    /// or `incoming`, the value flowing in from a connector/fork — is routed to
    /// the one declared argument left unnamed.
    async fn source_request(
        &self,
        target: &str,
        args: &[Word],
        incoming: Option<&[u8]>,
    ) -> Result<RoutedRequest, String> {
        Ok(self.source_request_routed(target, args, incoming).await?.0)
    }

    /// [`source_request`](Self::source_request), with the name of the argument the piped or
    /// positional value was routed to, when one was.
    async fn source_request_routed(
        &self,
        target: &str,
        args: &[Word],
        incoming: Option<&[u8]>,
    ) -> Result<(RoutedRequest, Option<String>), String> {
        self.source_request_routed_using(target, args, incoming, None)
            .await
    }

    async fn source_request_routed_using(
        &self,
        target: &str,
        args: &[Word],
        incoming: Option<&[u8]>,
        known_contract: Option<Description>,
    ) -> Result<(RoutedRequest, Option<String>), String> {
        let iri = parse_target(target)?;

        // The contract is only needed to recognise named arguments and route the
        // value; a bare `source <iri>` (no args, no pipe) skips the lookup — unless a
        // batch's piped stdin is waiting, which may be this stage's value (see
        // `stdin_for_the_required_argument`). A stdin KNOWN to be empty is not waiting
        // (ledger #1305): it can fill nothing, so its contract is not worth fetching.
        let stdin_waiting = incoming.is_none() && self.stdin_may_offer();
        let needs_contract =
            known_contract.is_some() || !args.is_empty() || incoming.is_some() || stdin_waiting;
        let description = if known_contract.is_some() {
            known_contract
        } else if needs_contract {
            self.describe_struct(&iri).await
        } else {
            None
        };
        let declared = declared_arguments(description.as_ref());

        // Split args into named (`key=value` with a declared key) and positional.
        // `as` is reserved: it's the universal content-negotiation selector (which
        // representation face to render), carried as an arg on the request, NOT
        // endpoint input. So it's always named — otherwise, on an endpoint that
        // doesn't declare `as`, it falls to positional and, in a pipe, collides
        // with the piped value (`… | ep as=text/turtle` used to error).
        // On an OPEN argument set every `key=value` word is named (ledger #1547).
        let open = takes_open_arguments(description.as_ref(), Verb::Source);
        let mut words: Vec<(&str, &str)> = Vec::new();
        let mut references: Vec<(&str, Iri)> = Vec::new();
        let mut positional: Vec<&str> = Vec::new();
        for arg in args {
            match arg.split_once('=') {
                // An unquoted `key=<iri>` is a reference (ledger #2508), which the kernel
                // settles by the target's contract.
                Some((key, value)) if is_named_argument(&declared, open, key) => {
                    match arg.reference().filter(|_| key != "as") {
                        Some(reference) => references.push(reference?),
                        None => words.push((key, value)),
                    }
                }
                // A word that NAMES an argument the contract does not declare is a typo,
                // refused rather than sent as text (ledger #2502): `toUpper inn=abc` used to
                // answer `INN=ABC`. Without a contract (`description` is None) routing still
                // fails open, as `last_contract_notes` reports.
                Some((key, _)) if description.is_some() && looks_like_argument_name(key) => {
                    return Err(undeclared_argument(iri.as_str(), &declared, key, arg))
                }
                _ => positional.push(arg),
            }
        }
        // A list argument's repeats join; any other repeat is refused (ledger #387, #1547).
        let named = join_named(description.as_ref(), Verb::Source, &words)?;
        let named: Vec<(&str, &str)> = named
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        refuse_a_repeated_reference(&words, &references)?;
        // Every name given, by value or by reference: what routing must leave alone.
        let names: Vec<&str> = named
            .iter()
            .map(|(name, _)| *name)
            .chain(references.iter().map(|(name, _)| *name))
            .collect();
        let positional = (!positional.is_empty()).then(|| positional.join(" "));

        // A batch's piped stdin, when this stage has no other value and a required
        // argument is left for it (ledger #1166).
        let stdin = if incoming.is_none() && positional.is_none() && stdin_waiting {
            self.stdin_for_the_required_argument(&iri, description.as_ref(), &names)
        } else {
            None
        };

        // The value to route comes from the pipe xor the positional text — never
        // both (a piped stage's input is the pipe, so a literal has nowhere else
        // to go).
        let value: Option<&[u8]> = match (incoming, positional.as_deref()) {
            (Some(_), Some(_)) => {
                return Err(format!(
                    "`{}` takes its input from the pipe — drop the literal input",
                    iri.as_str()
                ))
            }
            (Some(value), None) => Some(value),
            (None, Some(value)) => Some(value.as_bytes()),
            (None, None) => stdin.as_deref(),
        };

        let mut request = Request::new(Verb::Source, iri.clone());
        for (name, value) in &named {
            request = request.with_arg(*name, ArgRef::Inline(value.as_bytes().to_vec()));
        }
        for (name, reference) in references {
            request = request.with_arg(name, ArgRef::Reference(reference));
        }

        let mut routed = None;
        if let Some(value) = value {
            let name = route_value_name(&iri, description.as_ref(), &names)?;
            routed = Some(name.to_string());
            request = request.with_arg(name, ArgRef::Inline(value.to_vec()));
        }
        Ok((
            RoutedRequest {
                request,
                contract: needs_contract.then_some(description),
            },
            routed,
        ))
    }

    /// The batch's one-shot piped stdin, taken for a `source` stage that would otherwise
    /// FAIL for want of it: no pipe and no positional value reached the stage, and the
    /// routing rule ([`route_value_name`]) names exactly one unfilled argument that is
    /// REQUIRED.
    ///
    /// Ledger #1166: `cat q.rq | ikigai -c 'source urn:…:graph-select graph=G'` failed with
    /// "missing required argument `query`", because stdin reached only a content-less
    /// `sink`. The routing rule itself was right (a positional query filled `query`, mount
    /// included); the value simply never arrived.
    ///
    /// ★ Why so narrow. Reading stdin is the hazard ledger #1088 fixed for sinks — an
    /// inherited pipe nobody writes, and a `-c` inside a `while read` loop that must not
    /// swallow the loop's input. So stdin is touched only where the request could not
    /// succeed without a value: a stage whose leftover argument is OPTIONAL, or that has
    /// none, never reads it, and nor does any stage after the first. An idle stdin answers
    /// `None` after the grace, and the stage fails exactly as it did before.
    fn stdin_for_the_required_argument(
        &self,
        iri: &Iri,
        description: Option<&Description>,
        named: &[&str],
    ) -> Option<Vec<u8>> {
        let description = description?;
        let name = route_value_name(iri, Some(description), named).ok()?;
        // Required, or a group's pipe member with no member named (ledger #1547): the same
        // set the routing rule reads, so stdin fills exactly what a pipe would.
        if !required_slots(description, named).contains(&name) {
            return None;
        }
        // Take FIRST, then read: a deferred reader may block, and holding the RefCell
        // borrow across that is a deadlock waiting to happen (as in `write_request`).
        let piped = self.piped_input.borrow_mut().take();
        piped?.read(&name)
    }

    /// Build the `Sink` [`Request`] for a `sink <iri> [key=value …]` pipeline
    /// stage — the write dual of [`source_request`](Self::source_request). Leading
    /// words shaped `key=value` whose key is a *declared* argument of the target
    /// (or the reserved conneg selector `as`) are routed as named arguments; the
    /// piped upstream value fills `content`. Unlike the top-level `sink` command,
    /// whose content is the verbatim spec remainder, a pipeline sink's content is
    /// the previous stage's output — so a stray positional word (which would have
    /// nowhere to go) is a usage error rather than silent content. A named
    /// `content=` wins over the pipe fallback when nothing is piped in (a fork
    /// branch or a lone `sink` stage) and is refused as a second body when
    /// something is.
    async fn sink_request(
        &self,
        target: &str,
        args: &[Word],
        incoming: Option<&[u8]>,
    ) -> Result<RoutedRequest, String> {
        let iri = parse_target(target)?;

        // The contract is only consulted to recognise named arguments; a bare
        // `… | sink <iri>` (content-only, the common case) skips the lookup.
        let needs_contract = args.iter().any(|arg| arg.contains('='));
        let description = if needs_contract {
            self.describe_struct(&iri).await
        } else {
            None
        };
        let declared = declared_arguments(description.as_ref());
        // On an OPEN argument set every `key=value` word is named (ledger #1547).
        let open = takes_open_arguments(description.as_ref(), Verb::Sink);

        let mut request = Request::new(Verb::Sink, iri.clone());
        let mut content_named = false;
        let mut words: Vec<(&str, &str)> = Vec::new();
        let mut references: Vec<(&str, Iri)> = Vec::new();
        for arg in args {
            match arg.split_once('=') {
                // `as` is the universal conneg selector (carried as an arg, not
                // endpoint input), so it is always a named argument. Any other unquoted
                // `key=<iri>` is a reference (ledger #2508).
                Some((key, value)) if is_named_argument(&declared, open, key) => {
                    match arg.reference().filter(|_| key != "as") {
                        Some(reference) => references.push(reference?),
                        None => words.push((key, value)),
                    }
                }
                _ => {
                    return Err(format!(
                        "`sink {}` takes its content from the pipe — name arguments with \
                         `key=value` (unexpected `{arg}`)",
                        iri.as_str()
                    ))
                }
            }
        }
        // A list argument's repeats join; any other repeat is refused (ledger #387, #1547).
        for (key, value) in join_named(description.as_ref(), Verb::Sink, &words)? {
            content_named |= key == "content";
            request = request.with_arg(key, ArgRef::Inline(value.into_bytes()));
        }
        refuse_a_repeated_reference(&words, &references)?;
        for (key, reference) in references {
            content_named |= key == "content";
            request = request.with_arg(key, ArgRef::Reference(reference));
        }

        // Same last-wins hazard as the top-level `sink`: a named `content=` must survive,
        // so the pipe fallback below cannot run unconditionally. Here the competing body is
        // the pipe itself, and a stage fed by a pipe that also names its content has two
        // bodies — the same ambiguity a stray positional word already refuses.
        if content_named {
            if incoming.is_some() {
                return Err(format!(
                    "`sink {}` was given content twice — named `content=` and the piped \
                     value; drop one",
                    iri.as_str()
                ));
            }
            return Ok(RoutedRequest {
                request,
                contract: needs_contract.then_some(description),
            });
        }

        // The piped upstream value is the content (empty if nothing flows in).
        let content = incoming.unwrap_or(&[]);
        Ok(RoutedRequest {
            request: request.with_arg("content", ArgRef::Inline(content.to_vec())),
            contract: needs_contract.then_some(description),
        })
    }

    /// Report whether resolving `spec` would be served from the cache, without
    /// resolving it. `spec` is a single `<iri> [key=value …] [input]` — the same
    /// surface and presentation policy as one `source` stage, but no pipelines
    /// (there is nothing to thread through). Contract reads for routing or
    /// presentation may themselves be cached.
    async fn run_cache(&self, spec: &str) -> Result<String, String> {
        let mut pipeline = parse_spec(spec)?;
        // `cache … as-of=<instant>` probes the corridor's partition — the question "would this
        // as-of read be served from the cache" — never the root's.
        let scope = self.as_of_scope(take_as_of(&mut pipeline)?.as_ref())?;
        self.in_scope(scope, self.probe_cache(pipeline)).await
    }

    /// [`run_cache`](Self::run_cache) inside the line's chain.
    async fn probe_cache(&self, pipeline: Pipeline) -> Result<String, String> {
        let words = match pipeline {
            Pipeline {
                first: Node::Source(words),
                rest,
            } if rest.is_empty() => words,
            _ => {
                return Err("`cache` checks a single resource — no `|`, `..`, or `( )`".to_string())
            }
        };
        let (target, args) = words.split_first().ok_or("expected an IRI")?;
        let request = self.source_request(target, args, None).await?;
        let request = self.prepare_request(request, true).await;
        let scope = self.line_scope();
        Ok(
            if self
                .resolver
                .is_cached_in(&request, &self.capability.borrow(), &scope)
            {
                "cached".to_string()
            } else {
                "not cached".to_string()
            },
        )
    }

    /// `cap` command: show, narrow, reset, or seal the session capability.
    ///
    /// `cap` shows the current authority; `cap <scope|profile>…` combines the scopes
    /// named by each word, expanding registered profiles (e.g. `cap read-only lisp`)
    /// and `net-<host>` shorthand, and narrows to that union intersected with what's
    /// already held. `cap reset` returns to the session's identity. Narrowing is
    /// REVERSIBLE — `cap reset`, `login` and `logout` widen it again — so it is how the
    /// owner steps down for a while (the runbook's and the tutorial's narrow-then-reset).
    /// `cap seal [scope|profile…]` takes the same words
    /// for a hand-off: it narrows (when given words) and then makes the result the
    /// session's floor, one-way, so the holder can never widen back.
    fn run_cap(&self, rest: &str) -> Result<String, String> {
        let rest = rest.trim();
        if rest.is_empty() {
            return Ok(self.describe_capability());
        }
        if rest == "reset" {
            *self.capability.borrow_mut() = self.identity.borrow().clone();
            return Ok(format!(
                "reset to identity — {}",
                self.describe_capability()
            ));
        }
        let (word, scopes) = split_first_word(rest);
        if word == "seal" {
            let scopes = scopes.trim();
            if !scopes.is_empty() {
                self.narrow(scopes)?;
            }
            self.seal();
            return Ok(format!("sealed — {}", self.describe_capability()));
        }
        self.narrow(rest)?;
        Ok(format!("narrowed — {}", self.describe_capability()))
    }

    /// Narrow the session capability to `words`: each registered profile name expands
    /// to its scopes, so profiles combine; otherwise the word is a scope, with a
    /// `net-<host>` shorthand for `urn:cap:net:<host>` so a session can be narrowed to
    /// one host without typing the full scope (e.g. `cap seal net-example.com` before handing outbound HTTP to an
    /// agent). A word that is none of those is refused and nothing narrows.
    fn narrow(&self, words: &str) -> Result<(), String> {
        let scopes = self.cap_scopes(words.split_whitespace())?;
        let narrowed = self.capability.borrow().attenuate(scopes);
        *self.capability.borrow_mut() = narrowed;
        Ok(())
    }

    /// The scopes a `cap` argument names: each word expands as a registered profile
    /// first, then as `net-<host>` shorthand or a `urn:cap:` IRI. Profiles combine.
    /// The first unrecognized word is REFUSED by name (ledger #105), since a scope
    /// that is not one grants nothing, and accepting it turned a misspelling into a
    /// silent no-op grant whose denial surfaced later, somewhere else.
    fn cap_scopes<'w>(&self, words: impl Iterator<Item = &'w str>) -> Result<Vec<String>, String> {
        let profiles = self.profiles.borrow();
        let mut scopes = Vec::new();
        for word in words {
            if let Some(profile) = profiles.get(word) {
                scopes.extend(profile.iter().cloned());
                continue;
            }
            let scope = expand_cap_shorthand(word);
            if is_cap_scope(&scope) {
                scopes.push(scope);
                continue;
            }
            let mut names: Vec<&str> = profiles.keys().map(String::as_str).collect();
            names.sort_unstable();
            let profiles = if names.is_empty() {
                String::new()
            } else {
                format!(", or a profile ({})", names.join(", "))
            };
            return Err(format!(
                "`{word}` is not a capability scope: a scope is a `urn:cap:` IRI, \
                 `net-<host>` (for `urn:cap:net:<host>`){profiles}"
            ));
        }
        Ok(scopes)
    }

    /// A one-line summary of the session capability — and, once sealed, of its floor.
    fn describe_capability(&self) -> String {
        let capability = self.capability.borrow().clone();
        let summary = format!("capability: {}", summarize(&capability));
        if !self.sealed.get() {
            return summary;
        }
        let floor = self.floor.borrow().clone();
        if floor == capability {
            format!("{summary} · sealed (this is the floor: `cap reset` cannot rise above it, and `login` and `logout` are refused)")
        } else {
            format!("{summary} · sealed at {}", summarize(&floor))
        }
    }

    /// `trace` command: resolve a resource **for real**, once, and show the actual
    /// execution — the client and capability it ran under, the transport it reached
    /// the kernel by, and the tree of resolutions the kernel recorded. Each node
    /// reports which **worker thread** ran it, how long it took, and whether the
    /// cache served it. Because it's the real resolution (not a structural walk), the
    /// tree reflects what truly happened: a plain resource is a single node, while a
    /// `compose` shows its `$a{…}` markers as the branches it fanned out — on
    /// distinct workers under `pool:N`, the same thread under the single-threaded
    /// default. Trace `urn:iki:fn:compose src=<shape>` to see the fan-out, not the bare
    /// shape (sourcing the shape itself really is one resolution). `--defaults`
    /// includes the kernel's `defaulted` notes; plain traces omit them so adding
    /// an optional input does not change transcripts.
    async fn run_trace(&self, spec: &str) -> Result<String, String> {
        let spec = spec.trim_start();
        let (defaults, spec) = match spec.strip_prefix("--defaults") {
            Some(rest) if rest.is_empty() || rest.starts_with(char::is_whitespace) => {
                (true, rest.trim_start())
            }
            _ => (false, spec),
        };
        let mut pipeline = parse_spec(spec)?;
        let scope = self.as_of_scope(take_as_of(&mut pipeline)?.as_ref())?;
        self.in_scope(scope, self.trace_line(pipeline, defaults))
            .await
    }

    /// [`run_trace`](Self::run_trace) inside the line's chain.
    async fn trace_line(&self, pipeline: Pipeline, defaults: bool) -> Result<String, String> {
        let words = match pipeline {
            Pipeline {
                first: Node::Source(words),
                rest,
            } if rest.is_empty() => words,
            _ => {
                return Err("`trace` follows a single resource — no `|`, `..`, or `( )`".to_string())
            }
        };
        let (target, args) = words.split_first().ok_or("expected an IRI")?;
        let request = self.source_request(target, args, None).await?;
        // Finish policy and its optional contract read before tracing the resolution.
        // The returned request is also the identity the trace must describe.
        let request = self.prepare_request(request, false).await;
        let iri = request.target.clone();
        let verb = request.verb;
        let capability = self.capability.borrow().clone();
        // A scoped (non-root) session annotates each node with the authority it ran
        // under — `cap ✓` on success, `cap ✗` on a denial; a root session has nothing
        // to attenuate, so the tree stays uncluttered (the header says it all).
        let scoped = capability.scopes().is_some();
        let entries = self.resolver.entries().unwrap_or_default();
        let mut out = vec![
            format!("trace  {iri}"),
            format!(
                "  client      ikigai repl  ·  {}",
                self.describe_capability()
            ),
            format!("  transport   {}", self.resolver.transport()),
        ];
        // A line in a chain says so in the header too: the chain it resolved in, and the instant
        // its clock was pinned at. The kernel ALSO stamps both on every event (`scope=`,
        // `scope-clock=` — `SCOPE_NOTE`, `SCOPE_CLOCK_NOTE`), which is where they show per node.
        let scope = self.line_scope();
        if !scope.is_empty() {
            let pinned = scope
                .now()
                .map(|t| format!("  ·  clock pinned at {} ms", t.as_millis()))
                .unwrap_or_default();
            out.push(format!("  scope       {scope}{pinned}"));
        }
        out.push(String::new());

        // Record one real resolution: the kernel reports a TraceEvent per invocation
        // — the actual execution, including the branches `compose` fans out onto
        // worker threads — which we reconstruct into a tree via each event's parent
        // span. The resolution genuinely runs, so its cache effects are real too.
        let collector = Arc::new(TraceCollector::default());
        self.resolver.set_tracer(collector.clone());
        let result = self
            .resolver
            .issue_as_async_in(request, &capability, None, scope)
            .await;
        self.resolver.clear_tracer();

        match result {
            Ok((representation, status)) => {
                let events = collector.take();
                if events.is_empty() {
                    // A resolver that doesn't trace (e.g. a wire resolver): one line.
                    let endpoint = endpoint_name(&entries, &iri);
                    let text = String::from_utf8_lossy(&representation.bytes);
                    let cap_note = if scoped { " · cap ✓" } else { "" };
                    out.push(format!(
                        "{}   {endpoint} · {} · {}b{cap_note}   → {}",
                        short_iri(iri.as_str()),
                        cache_word(status),
                        representation.bytes.len(),
                        preview_of(&text),
                    ));
                } else {
                    render_trace_tree(
                        &events,
                        &entries,
                        scoped,
                        defaults,
                        Some((&representation, verb, iri.as_str())),
                        &mut out,
                    );
                }
            }
            Err(error) => {
                // What the resolution DID before it failed is now the most useful part
                // (ledger #1063): since core 0.1.92 a failed invocation is a trace node, so
                // the collected tree shows which hop failed and with what kind. It used to be
                // dropped here for a single error line.
                let events = collector.take();
                if !events.is_empty() {
                    render_trace_tree(&events, &entries, scoped, defaults, None, &mut out);
                }
                // The real resolution aborted — surface where. A capability denial is
                // the authority dimension made visible (`cap ✗`). The kernel's own
                // `require_cap` now returns a *typed* `Error::Denied`, so recognize that
                // structurally; modules that still spell a denial as an `Endpoint` string
                // (ikigai-fs, until it adopts the typed variant) are bridged by the
                // "does not grant" phrase they share with the kernel's message.
                let tag = if is_denial(&error) {
                    "cap ✗ denied"
                } else {
                    "error"
                };
                out.push(format!("{}   {tag}: {error}", short_iri(iri.as_str())));
                // `trace` already holds the catalog, so the near-name hint costs nothing
                // extra here — and this is exactly where someone is hunting a name.
                if let ikigai_core::Error::Unresolved(missed) = &error {
                    let patterns: Vec<String> =
                        entries.iter().map(|entry| entry.pattern.clone()).collect();
                    if let Some(note) = suggest::note(missed.as_str(), &patterns) {
                        out.push(format!("{SUGGESTION_INDENT}{note}"));
                    }
                }
            }
        }
        Ok(out.join("\n"))
    }

    /// List the bindings of the kernel's root space (pattern → endpoint), or an
    /// error if the space doesn't support enumeration.
    fn run_list(&self) -> Result<String, String> {
        let entries = self
            .resolver
            .entries()
            .ok_or_else(|| "the current space does not support listing".to_string())?;
        if entries.is_empty() {
            return Ok("(no bindings)".to_string());
        }
        let width = entries
            .iter()
            .map(|entry| entry.pattern.chars().count())
            .max()
            .unwrap_or(0);
        let lines: Vec<String> = entries
            .iter()
            .map(|entry| {
                // A mounted binding names where it resolves; a local one stays quiet.
                let origin = entry
                    .origin
                    .as_deref()
                    .map(|o| format!("   [{o}]"))
                    .unwrap_or_default();
                format!("{:<width$}  → {}{origin}", entry.pattern, entry.endpoint)
            })
            .collect();
        Ok(lines.join("\n"))
    }

    /// `META` a resource, rendered to `ty`.
    async fn run_meta(&self, target: &str, ty: &str) -> Result<String, String> {
        let iri = parse_target(target)?;
        let request =
            Request::new(Verb::Meta, iri).with_arg("as", ArgRef::Inline(ty.as_bytes().to_vec()));
        self.run(request).await
    }

    /// `demo` command: sugar over the `urn:host:demo` resource. Bare `demo` reports
    /// the state (`source`); `demo on`/`demo off` (or any value the host accepts)
    /// flips it (`sink`). The engine stays generic — it just resolves the resource;
    /// the host owns the flag, so on a backend that doesn't bind `urn:host:demo` this
    /// reports a normal "unresolved" error.
    async fn run_demo(&self, rest: &str) -> Result<String, String> {
        let rest = rest.trim();
        if rest.is_empty() {
            self.run(Request::new(Verb::Source, parse_target("urn:host:demo")?))
                .await
        } else {
            self.run(
                self.write_request(Verb::Sink, &format!("urn:host:demo {rest}"))
                    .await?,
            )
            .await
        }
    }

    /// `history` / `history on|off` — sugar over the `urn:host:history` resource: bare
    /// reports the persistence state, an argument sinks the new state. Mirrors
    /// [`run_demo`](Self::run_demo); the host endpoint does the persisting.
    async fn run_history(&self, rest: &str) -> Result<String, String> {
        let rest = rest.trim();
        if rest.is_empty() {
            self.run(Request::new(
                Verb::Source,
                parse_target("urn:host:history")?,
            ))
            .await
        } else {
            self.run(
                self.write_request(Verb::Sink, &format!("urn:host:history {rest}"))
                    .await?,
            )
            .await
        }
    }

    /// Fetch a target's structured self-description via a `Meta` request rendered
    /// as `application/json`. `None` if it doesn't resolve or isn't JSON-renderable; the
    /// second case is UNAVAILABLE rather than absent, and is recorded as a
    /// [`ContractNote`] for the line (ledger #98).
    pub(crate) async fn describe_struct(&self, iri: &Iri) -> Option<Description> {
        match self.fetch_contract(iri).await {
            Ok(description) => Some(description),
            Err(None) => None,
            Err(Some(reason)) => {
                self.note_contract_unavailable(iri, reason);
                None
            }
        }
    }

    /// The fetch behind [`describe_struct`](Self::describe_struct), without its note:
    /// `Err(None)` when nothing resolves there (no contract, absent), `Err(Some(reason))`
    /// when the contract could not be read (unavailable). The error path's argument help
    /// reads through this, because a contract it merely failed to decorate a refusal with
    /// is not one the line's routing needed.
    async fn fetch_contract(&self, iri: &Iri) -> Result<Description, Option<String>> {
        let request = Request::new(Verb::Meta, iri.clone())
            .with_arg("as", ArgRef::Inline(b"application/json".to_vec()));
        // The contract fetch is internal plumbing — its cache outcome isn't part
        // of the user-facing tally, so the status is discarded. It resolves under
        // the session capability, like any request. Clone the capability so no
        // `Ref` borrow is held across the `.await`.
        let capability = self.capability.borrow().clone();
        // In the line's chain: a corridor may bind the target differently from the root, and
        // the contract that routes arguments must be the one the resolution will reach.
        let answer = self
            .resolver
            .issue_as_async_in(request, &capability, None, self.line_scope())
            .await;
        let representation = match answer {
            Ok((representation, _)) => representation,
            // Nothing resolves there: no contract to read. The request this contract was
            // for fails the same way, and says so itself.
            Err(ikigai_core::Error::Unresolved(_) | ikigai_core::Error::NotFound(_)) => {
                return Err(None)
            }
            Err(e) => return Err(Some(e.to_string())),
        };
        serde_json::from_slice(&representation.bytes).map_err(|e| {
            Some(format!(
                "its Meta answer is not a JSON description ({}): {e}",
                representation.repr_type.media_type
            ))
        })
    }

    /// A failed request as a face should say it: [`describe`]'s words, plus — for a typed
    /// argument refusal — what the target's own contract says about that argument
    /// (ledger #1499).
    ///
    /// ```text
    /// error: missing required argument `content`
    ///        `content`: the Turtle to read
    ///        pipe a value in or pass content=…
    /// ```
    ///
    /// The typed error's own words stay the FIRST line, unchanged, so a script that
    /// matches them still matches; core's `Display` and the wire form are untouched (the
    /// faces pin them). The contract is read only here, after the request has already
    /// failed, so it costs nothing on a request that succeeds. No contract — a kernel with
    /// no JSON Meta renderer, a target that does not declare the argument — leaves the
    /// message exactly as [`describe`] gives it.
    async fn explain_failure(&self, shape: &RequestShape, error: &ikigai_core::Error) -> String {
        self.note_failure(error);
        let text = describe(&*self.resolver, error, self.host_build.as_ref());
        let (name, missing) = match error {
            ikigai_core::Error::MissingArgument(name) => (name, true),
            ikigai_core::Error::InvalidArgument { name, .. } => (name, false),
            _ => return text,
        };
        let Ok(description) = self.fetch_contract(&shape.target).await else {
            return text;
        };
        let lines = argument_help(shape, &description, name, missing);
        if lines.is_empty() {
            return text;
        }
        let mut out = text;
        for line in lines {
            out.push('\n');
            out.push_str(SUGGESTION_INDENT);
            out.push_str(&line);
        }
        out
    }

    /// Offer presentation policy the routing contract without another lookup. A bare
    /// request fetches one only if the resolver opts in. Failed lookups are not retried.
    async fn prepare_request(&self, routed: RoutedRequest, is_output: bool) -> Request {
        let RoutedRequest { request, contract } = routed;
        let description = match contract {
            Some(description) => description,
            None if self.resolver.needs_request_contract(&request, is_output) => {
                // This optional read did not route arguments. A failed presentation
                // lookup must not claim that arguments were routed without a contract.
                self.fetch_contract(&request.target).await.ok()
            }
            None => None,
        };
        self.resolver.prepare_request(
            request,
            RequestContext {
                contract: description.as_ref(),
                is_output,
            },
        )
    }

    /// Issue a request, record how the resolver's cache served it, and decode the
    /// representation as UTF-8 text for display. The resolver reports the
    /// [`CacheStatus`] directly — for a remote kernel the server knows it without
    /// a probe.
    pub(crate) async fn run(&self, request: impl Into<RoutedRequest>) -> Result<String, String> {
        // No pipe upstream (sink / meta / a single source): resolve on its own merits.
        self.run_staged(request, None).await?.into_text()
    }

    /// Issue a request whose answer the engine interprets or discards rather than displays.
    pub(crate) async fn run_internal(&self, request: Request) -> Result<String, String> {
        self.run_staged_for(request.into(), None, false)
            .await?
            .into_text()
    }

    /// Issue a request — optionally carrying the upstream pipe `incoming` provenance,
    /// which the kernel folds into the result's cacheability — record how the cache
    /// served it, and return the stage's bytes plus its own provenance for the next
    /// stage. The resolver reports the [`CacheStatus`] directly (a remote kernel knows
    /// it without a probe).
    pub(crate) async fn run_staged(
        &self,
        request: impl Into<RoutedRequest>,
        incoming: Option<Provenance>,
    ) -> Result<Staged, String> {
        self.run_staged_for(request.into(), incoming, true).await
    }

    pub(crate) async fn run_staged_for(
        &self,
        request: RoutedRequest,
        incoming: Option<Provenance>,
        is_output: bool,
    ) -> Result<Staged, String> {
        Ok(Staged::from(
            self.run_repr_for(request, incoming, is_output).await?,
        ))
    }

    /// Issue a request in the line's chain under the session capability, record how the cache
    /// served it, and return the whole representation — media type included, which `show`
    /// needs and a pipe stage does not.
    pub(crate) async fn run_repr(
        &self,
        request: impl Into<RoutedRequest>,
        incoming: Option<Provenance>,
    ) -> Result<Representation, String> {
        self.run_repr_for(request.into(), incoming, true).await
    }

    async fn run_repr_for(
        &self,
        request: RoutedRequest,
        incoming: Option<Provenance>,
        is_output: bool,
    ) -> Result<Representation, String> {
        let request = self.prepare_request(request, is_output).await;
        let capability = self.capability.borrow().clone();
        // The empty chain takes the unscoped path inside `issue_as_async_in` on every resolver,
        // so a line with no `as-of=` and no host scope issues exactly what it issued before
        // chains existed.
        // The request is consumed by the issue; keep what the error path's argument help
        // needs to read the contract with.
        let shape = RequestShape::of(&request);
        let answer = self
            .resolver
            .issue_as_async_in(request, &capability, incoming, self.line_scope())
            .await;
        let (representation, status) = match answer {
            Ok(answer) => answer,
            Err(e) => return Err(self.explain_failure(&shape, &e).await),
        };
        let mut stats = self.cache.get();
        stats.record(status);
        self.cache.set(stats);
        Ok(representation)
    }
}

/// Lines a continuation up under the `error: ` prefix that the REPL, the `-c` batch
/// and the TUI each write in front of a message. Presentation, not protocol: the
/// prefix is the faces', so the indent that clears it belongs beside them.
const SUGGESTION_INDENT: &str = "       ";

/// A resolution failure as a **face** should say it: the typed error's own words,
/// plus a near-name suggestion when — and only when — the catalog actually binds one, and
/// then, when the host named its build ([`Engine::with_host_build`]), that build and how to
/// upgrade it.
///
/// ```text
/// error: no endpoint resolved for urn:iki:fn:toUpper
///        did you mean `urn:fn:toUpper`? (bound here)
///        this host is ikigai 0.1.18, and it binds no such name
///        a newer release may bind it; if a release newer than this build is available: cargo install --locked ikigai-cli
/// ```
///
/// [`ikigai_core::Error::Unresolved`] is deliberately untouched — it carries the fact
/// and nothing else, and its `Display` has no kernel to consult. Enrichment happens
/// here, where the resolver (and so the catalog) is in hand. With no candidate the
/// returned string is byte-identical to `error.to_string()` on an engine that named no
/// build, which is the property that keeps this from making every error noisier. The build
/// lines appear only under an unresolved name. The upgrade advice is conditional: this
/// build cannot know whether another release binds the name.
fn describe(
    resolver: &dyn Resolver,
    error: &ikigai_core::Error,
    host: Option<&HostBuild>,
) -> String {
    let mut text = error.to_string();
    let ikigai_core::Error::Unresolved(iri) = error else {
        return text;
    };
    // Only reached once a resolve has already failed, so the catalog read — a blocking
    // round-trip on a remote resolver — is off every hot path.
    if let Some(entries) = resolver.entries() {
        let patterns: Vec<String> = entries.into_iter().map(|entry| entry.pattern).collect();
        if let Some(note) = suggest::note(iri.as_str(), &patterns) {
            text.push_str(&format!("\n{SUGGESTION_INDENT}{note}"));
        }
    }
    if let Some(host) = host {
        text.push_str(&format!(
            "\n{SUGGESTION_INDENT}this host is {}, and it binds no such name\n\
             {SUGGESTION_INDENT}a newer release may bind it; if a release newer than this \
             build is available: {}",
            host.version, host.upgrade
        ));
    }
    text
}

/// What the error path needs from a request it no longer holds: issuing consumes it, and
/// the argument help reads the target's contract only after the request has failed.
struct RequestShape {
    verb: Verb,
    target: Iri,
    /// The arguments the request carried by name.
    named: Vec<String>,
}

impl RequestShape {
    fn of(request: &Request) -> Self {
        RequestShape {
            verb: request.verb,
            target: request.target.clone(),
            named: request.args.keys().cloned().collect(),
        }
    }
}

/// The lines a typed argument refusal of `name` gains from the target's contract
/// (ledger #1499), in order: the argument's own summary (and, for an enumeration, what it
/// accepts), then — for a MISSING argument that a value would fill — how to give it. Empty
/// when the contract does not declare `name` for the request's verb, or says nothing
/// about it, so an endpoint refusing on behalf of an argument it does not own (a
/// sub-request's) borrows nobody's description.
fn argument_help(
    shape: &RequestShape,
    description: &Description,
    name: &str,
    missing: bool,
) -> Vec<String> {
    let inputs = verb_inputs(description, shape.verb);
    let Some(spec) = inputs.iter().find(|input| input.name == name) else {
        return Vec::new();
    };
    let mut lines = Vec::new();
    // One line under the `error: ` prefix: a summary written across lines is folded.
    let mut about = spec
        .summary
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if !spec.one_of.is_empty() {
        let accepted = format!("one of: {}", spec.one_of.join(", "));
        about = if about.is_empty() {
            accepted
        } else {
            format!("{about} ({accepted})")
        };
    }
    if !about.is_empty() {
        lines.push(format!("`{name}`: {about}"));
    }
    if missing && spec.source == InputSource::Argument && takes_the_value(shape, description, name)
    {
        lines.push(format!("pipe a value in or pass {name}=…"));
    }
    lines
}

/// Whether a piped or positional value would land on `name` for this request — the
/// engine's own routing rule, asked again: a Sink's or Delete's value is always its
/// `content`, and a Source's goes where [`route_value_name`] sends it. `name` itself is
/// left out of the named set, so an argument given EMPTY (and refused as missing) still
/// counts as the value's.
fn takes_the_value(shape: &RequestShape, description: &Description, name: &str) -> bool {
    match shape.verb {
        Verb::Sink | Verb::Delete => name == "content",
        Verb::Source => {
            let named: Vec<&str> = shape
                .named
                .iter()
                .map(String::as_str)
                .filter(|named| *named != name)
                .collect();
            route_value_name(&shape.target, Some(description), &named).is_ok_and(|to| to == name)
        }
        _ => false,
    }
}

/// The inputs a target declares for `verb`, read through `action_specs()` so the flat and
/// the per-verb authoring forms answer alike (see [`source_inputs`]); a contract that
/// declares no such verb keeps the flat list.
fn verb_inputs(description: &Description, verb: Verb) -> Vec<ikigai_core::ArgSpec> {
    description
        .action_specs()
        .into_iter()
        .find(|action| action.verb == verb)
        .map(|action| action.inputs)
        .unwrap_or_else(|| description.inputs.clone())
}

/// `config` command: with no argument, show the config file and current
/// properties; with `<key>=<value>`, validate and persist the property.
fn run_config(rest: &str) -> Result<String, String> {
    let rest = rest.trim();
    if rest.is_empty() {
        return Ok(config_summary());
    }
    let (key, value) = parse_config_assignment(rest)?;
    let path = config::set(key, &value).map_err(|e| format!("could not save config: {e}"))?;
    let mut message = format!("{key} = {value}  (saved to {})", path.display());
    if key == "keybindings" && !config::keybindings_supported(&value) {
        message.push_str(&format!(
            "\nnote: `{value}` keybindings aren't implemented yet — emacs is used until they are"
        ));
    }
    Ok(message)
}

/// Show the config file path and the current value of each known property.
///
/// `scheduler` is listed even though the host, not the engine, acts on it: it is the
/// setting that decides whether `( a ; b )` and `..` actually fan out, and at the default
/// `single` they run one after another. A width nobody can see is a width nobody sets —
/// `urn:kernel:scheduler` reports the LIVE one, this reports the CONFIGURED one.
fn config_summary() -> String {
    let location = config::path().map_or_else(
        || "(no config directory — set $XDG_CONFIG_HOME, $HOME or $USERPROFILE to an absolute path)".to_string(),
        |path| path.display().to_string(),
    );
    let keybindings = config::get("keybindings").unwrap_or_else(|| "emacs (default)".to_string());
    let scheduler = config::get("scheduler").unwrap_or_else(|| "single (default)".to_string());
    format!("config file: {location}\nkeybindings = {keybindings}\nscheduler = {scheduler}")
}

/// Parse and validate a `config` assignment into a `(property, value)`. Pure —
/// the write happens in [`run_config`].
fn parse_config_assignment(rest: &str) -> Result<(&'static str, String), String> {
    let (key, value) = rest.split_once('=').ok_or_else(|| {
        "usage: `config <key>=<value>` (e.g. `config keybindings=emacs`), or `config` to show \
         current settings"
            .to_string()
    })?;
    let key = match key.trim() {
        "keybindings" => "keybindings",
        other => return Err(format!("unknown property `{other}` (known: keybindings)")),
    };
    let value = value.trim().trim_matches(['"', '\'']).trim();
    if value.is_empty() {
        return Err(format!("`{key}` needs a value, e.g. `config {key}=emacs`"));
    }
    Ok((key, value.to_string()))
}

/// Which declared argument a by-value input fills — a pipe, a mapped item, a fork's
/// input, or positional text on the command line.
///
/// The text face's one implicit routing decision, stated in one place so the runner and
/// the plan renderer cannot drift apart about it: `source_request` calls it to build a
/// request, and `Engine::build_plan` calls it to write the resolved name into the graph.
///
/// `named` is the arguments already set by name (including the reserved `as`).
///
/// ⚠ The `None` arm is the one that fails OPEN: an endpoint whose contract could not be
/// fetched routes to the conventional `in`, so on a kernel with no JSON Meta renderer
/// every pipe appears to work and a routing defect is invisible (cli PENDING §7).
pub(crate) fn route_value_name(
    iri: &Iri,
    description: Option<&Description>,
    named: &[&str],
) -> Result<String, String> {
    // No contract: assume the conventional `in`, as before.
    let Some(description) = description else {
        return Ok("in".to_string());
    };
    // ★ The SOURCE action's by-value arguments only (ledger #1296). `declared_arguments`
    // unions every verb's inputs, which is right for recognizing a `key=value` word and wrong
    // here: a value reaching a `source` stage could land on a Sink- or Delete-only argument
    // (`content`), or be called ambiguous because of one.
    let mut declared: Vec<String> = Vec::new();
    for input in source_inputs(description) {
        if input.source == InputSource::Argument && !declared.contains(&input.name) {
            declared.push(input.name);
        }
    }
    // ★ Input groups (ledger #1547). A member of an exactly-one or at-most-one group that
    // already has a member named is not a place a value may go: routing it there would
    // break the group, so the value is refused here as "already set" rather than routed
    // and then refused by the checker as "got both".
    let action = verb_action(description, Verb::Source);
    let excluded: Vec<&str> = action
        .as_ref()
        .map(|action| action.excluded_by_groups(named))
        .unwrap_or_default();
    let remaining: Vec<&str> = declared
        .iter()
        .map(String::as_str)
        .filter(|name| !named.contains(name) && !excluded.contains(name))
        .collect();
    match remaining.as_slice() {
        [name] => Ok((*name).to_string()),
        // Only a declared, closed Source rules out a value. An open set accepts
        // `in`, and an undeclared Source makes no promise about what it accepts.
        [] if source_inputs(description).is_empty() => match action {
            Some(action) if !matches!(action.arguments, ikigai_core::Arguments::Open(_)) => {
                Err(format!("{} takes no value.", iri.as_str()))
            }
            _ => Ok("in".to_string()),
        },
        [] if declared.is_empty() => Err(format!(
            "`{}` takes no by-value argument — its parameter is captured from the \
             identifier, so put the value in the IRI",
            iri.as_str()
        )),
        [] => Err(format!(
            "`{}` has no argument left for the value — every declared argument is already \
             set by name",
            iri.as_str()
        )),
        many => {
            // Several inputs are unnamed — but optional ones default to unset, so if
            // exactly one *required* input is unnamed, the piped/positional value fills it
            // (e.g. `… | urn:jsonld:flatten` → `content`, leaving optional `base` unset).
            // Only genuinely ambiguous when 2+ required inputs are still unnamed.
            //
            // ★ A group's PIPE member counts as required here while no member of its group
            // is named (`ActionSpec::pipe_slots`, ledger #1547). A group member is declared
            // optional, so without this an endpoint that moves a piped-or-named intake into
            // `exactly_one(["content", "in"]).pipe("content")` would leave every pipeline.
            let slots = required_slots(description, named);
            let required: Vec<&str> = many
                .iter()
                .copied()
                .filter(|name| slots.iter().any(|slot| slot == name))
                .collect();
            match required.as_slice() {
                [name] => Ok((*name).to_string()),
                _ => Err(format!(
                    "`{}` accepts multiple arguments ({}); name one with `key=value`",
                    iri.as_str(),
                    many.join(", ")
                )),
            }
        }
    }
}

/// The inputs a target's SOURCE reads, which is what every by-value routing decision is
/// about: a pipe, a positional value and a batch's stdin all land on a `source` stage.
///
/// ⚠ Not `description.inputs`. That is the FLAT authoring form only; an endpoint that
/// declares per-verb [`ActionSpec`](ikigai_core::ActionSpec)s puts its inputs on the action
/// and may leave the flat list empty, so "is `content` required?" read `false` for every
/// such endpoint (ledger #1272: `urn:nl:sparql:check`, whose one required `content` then
/// never took a batch's stdin). `action_specs()` normalizes both forms, an explicit action
/// winning for its verb, so this is the Source action's inputs either way. A description
/// that declares no Source verb at all keeps the flat list, as before.
fn source_inputs(description: &Description) -> Vec<ikigai_core::ArgSpec> {
    verb_inputs(description, Verb::Source)
}

/// The action a target declares for `verb`, through `action_specs()` (both authoring
/// forms); `None` when it declares no such verb.
fn verb_action(description: &Description, verb: Verb) -> Option<ikigai_core::ActionSpec> {
    description
        .action_specs()
        .into_iter()
        .find(|action| action.verb == verb)
}

/// The names a piped, positional or stdin value may fill on a target's Source, given the
/// arguments already `named`: its REQUIRED by-value inputs, plus the pipe member of every
/// exactly-one or at-least-one group none of whose members is named
/// (`ActionSpec::pipe_slots`, ledger #1547). The one "required set" both the routing rule
/// ([`route_value_name`]) and a batch's stdin rule read, so they cannot disagree.
fn required_slots(description: &Description, named: &[&str]) -> Vec<String> {
    let mut slots: Vec<String> = source_inputs(description)
        .into_iter()
        .filter(|input| input.required && input.source == InputSource::Argument)
        .map(|input| input.name)
        .collect();
    if let Some(action) = verb_action(description, Verb::Source) {
        for slot in action.pipe_slots(named) {
            if !slots.iter().any(|s| s == slot) {
                slots.push(slot.to_string());
            }
        }
    }
    slots
}

/// Whether a target's `verb` takes an OPEN argument set (`Arguments::Open`, ledger #1547):
/// any name beyond its declared inputs is an argument (`compose`'s template markers). On
/// such an action every `key=value` word is a named argument, so a positional value that
/// contains `=` has to be piped or quoted there.
pub(crate) fn takes_open_arguments(description: Option<&Description>, verb: Verb) -> bool {
    description
        .and_then(|description| verb_action(description, verb))
        .is_some_and(|action| matches!(action.arguments, ikigai_core::Arguments::Open(_)))
}

/// Whether the word `key=…` is a named argument of a target's `verb`: the reserved `as`,
/// a declared by-value argument (any verb's: see [`declared_arguments`]), or any name at
/// all on an open argument set ([`takes_open_arguments`]).
pub(crate) fn is_named_argument(declared: &[String], open: bool, key: &str) -> bool {
    key == "as" || open || declared.iter().any(|name| name == key)
}

/// Whether the `key` of a `key=value` word reads as an argument NAME: a letter, then
/// letters, digits, `_` or `-`. Such a word is an attempt to name an argument; anything else
/// that holds `=` (`2+2=4`, `=x`, a quoted `"x y=z"`) is text.
pub(crate) fn looks_like_argument_name(key: &str) -> bool {
    let mut chars = key.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// The refusal for `word`, whose `key` names no argument `target` declares: what it does
/// declare, and how to send the word as text instead (name the argument it should fill).
fn undeclared_argument(target: &str, declared: &[String], key: &str, word: &str) -> String {
    undeclared_argument_with_fill(target, declared, key, word, None)
}

fn undeclared_argument_with_fill(
    target: &str,
    declared: &[String],
    key: &str,
    word: &str,
    fill: Option<&str>,
) -> String {
    let names = if declared.is_empty() {
        "it declares no arguments".to_string()
    } else {
        let names: Vec<String> = declared.iter().map(|name| format!("`{name}`")).collect();
        format!("its arguments: {}", names.join(", "))
    };
    let fill = fill.unwrap_or(match declared {
        [only] => only.as_str(),
        _ => "<argument>",
    });
    let text = word.replace('\\', "\\\\").replace('"', "\\\"");
    format!(
        "`{target}` declares no argument `{key}` ({names}). To send `{word}` as text, name \
         the argument it fills: {fill}=\"{text}\""
    )
}

/// One value per name for a stage about to become a [`Request`] (which holds one value per
/// name): the repeats of a LIST argument JOINED with its separator's canonical character,
/// so `graph=A graph=B` and `graph=A,B` are one request and one cache key; a repeat of any
/// other name refused as [`given_twice`] (ledger #387, #1547). The rule is core's
/// (`ActionSpec::join_repeats`), applied to the target's action for `verb`. With no
/// contract, or no such action, nothing is a list and every repeat is refused.
pub(crate) fn join_named(
    description: Option<&Description>,
    verb: Verb,
    named: &[(&str, &str)],
) -> Result<Vec<(String, String)>, String> {
    let action = description.and_then(|description| verb_action(description, verb));
    let Some(action) = action else {
        if let Some(name) = first_repeated(named.iter().map(|(name, _)| *name)) {
            return Err(given_twice(name));
        }
        return Ok(named
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect());
    };
    let proposed = ikigai_core::ProposedArgs::from_pairs(named.iter().copied());
    let joined = action
        .join_repeats(&proposed)
        .map_err(|error| error.to_string())?;
    Ok(joined
        .pairs()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect())
}

/// Whether a target's DELETE declares a `content` argument, which is what lets a `-c`
/// batch's piped stdin reach a content-less `delete` (ledger #1230). Read through
/// `action_specs()`, so a per-verb contract and the flat authoring form answer alike; no
/// contract, or a contract with no Delete, is `false`.
fn delete_takes_content(description: Option<&Description>) -> bool {
    description.is_some_and(|description| {
        description
            .action_specs()
            .into_iter()
            .filter(|action| action.verb == Verb::Delete)
            .any(|action| action.inputs.iter().any(|input| input.name == "content"))
    })
}

/// The names of a target's declared by-value arguments, in declaration order.
/// Binding inputs (captured from the IRI) and an absent contract yield none.
pub(crate) fn declared_arguments(description: Option<&Description>) -> Vec<String> {
    let Some(description) = description else {
        return Vec::new();
    };
    let mut names: Vec<String> = Vec::new();
    let mut add = |input: &ikigai_core::ArgSpec| {
        if input.source == InputSource::Argument && !names.iter().any(|n| n == &input.name) {
            names.push(input.name.clone());
        }
    };
    // The flat inputs (the single-verb / 93% authoring form)...
    for input in &description.inputs {
        add(input);
    }
    // ...plus every per-verb ActionSpec's inputs, so an argument declared on a specific
    // verb — a multi-verb endpoint like the tuplespace, whose `take` (Delete) takes
    // `match=`/`tuple=` — is recognized and routed as a named argument too, not mistaken
    // for positional content. `action_specs()` normalizes both authoring forms (a
    // flat-only verb synthesizes a spec from `inputs`), so this de-dupes cleanly.
    for action in description.action_specs() {
        for input in &action.inputs {
            add(input);
        }
    }
    names
}

/// How a stage's output feeds the next stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Connector {
    /// `|` — pass the whole output as the next stage's input.
    Pipe,
    /// `..` — map the next stage over the output's newline-separated items.
    Map,
}

/// If every branch is a lone `source` stage (no `|`, `..`, or nested `( )`), return
/// their word lists — the case a fork can resolve concurrently. `None` if any branch
/// is multi-stage or itself a fork, in which case the fork runs sequentially (so a
/// spawned branch is always a single resolve, never something that re-enters the
/// parallel path).
fn single_source_branches(branches: &[Pipeline]) -> Option<Vec<&[Word]>> {
    branches
        .iter()
        .map(|branch| match &branch.first {
            Node::Source(words) if branch.rest.is_empty() => Some(words.as_slice()),
            _ => None,
        })
        .collect()
}

/// One stage of a pipeline.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Node {
    /// A `source` leaf: the first word is the IRI, the rest the literal input.
    Source(Vec<Word>),
    /// A `sink` leaf: a stage written `sink <iri> [key=value …]`. The first word
    /// is the target IRI, the rest leading named arguments; the piped upstream
    /// value fills the sink's `content`. This is the pipeline write-terminal —
    /// `A | B | sink <iri>` stores `B`'s output — mirroring the top-level `sink`
    /// command, whose content instead comes verbatim from the spec.
    Sink(Vec<Word>),
    /// A `( … ; … )` fork: each branch is run on the same input, outputs joined.
    Fork(Vec<Pipeline>),
}

/// A non-first stage and the connector that feeds it from the previous stage.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Step {
    pub(crate) connector: Connector,
    pub(crate) node: Node,
}

/// A pipeline: a first stage followed by connector-fed stages. A branch of a
/// fork is itself a `Pipeline`, so forks nest.
///
/// ★ `pub(crate)`, deliberately not `pub`. [`plan`](crate::plan) walks this tree to build
/// an `ik:Process` graph, which needs the fields — but the AST is an internal reading of
/// the grammar, not an API. A *public* field is a flag day for every consumer the day a
/// stage grows one (`Resolved.canonical` broke published `ikigai-resolve` 0.1.16 on
/// crates.io exactly that way), and nothing outside this crate should be parsing specs.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Pipeline {
    pub(crate) first: Node,
    pub(crate) rest: Vec<Step>,
}

/// A word of a stage: its already-unquoted text, and whether any of it was quoted.
///
/// The text is what every reader of a stage sees (it derefs to `str`). Quotedness is kept
/// for the one reading that depends on it (ledger #2508): an unquoted `key=<iri>` sends a
/// reference, while a quoted `key="<urn:x>"` (or `"key=<urn:x>"`) is literal text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Word {
    text: String,
    quoted: bool,
}

/// A word as typed without quotes.
#[cfg(test)]
impl From<&str> for Word {
    fn from(text: &str) -> Self {
        Self {
            text: text.to_string(),
            quoted: false,
        }
    }
}

impl Word {
    /// Whether any of the word was quoted.
    pub(crate) fn is_quoted(&self) -> bool {
        self.quoted
    }

    /// The reference an unquoted `key=<iri>` word names: `None` for any other word, and the
    /// refusal for an unquoted `key=<…>` whose inside is not an IRI, which says how to send
    /// it as text instead.
    pub(crate) fn reference(&self) -> Option<Result<(&str, Iri), String>> {
        if self.quoted {
            return None;
        }
        let (key, value) = self.text.split_once('=')?;
        let inner = value.strip_prefix('<')?.strip_suffix('>')?;
        Some(Iri::parse(inner).map(|iri| (key, iri)).map_err(|e| {
            format!(
                "`{word}` names a reference, and `{inner}` is not an IRI ({e}); quote the \
                 value to send it as text: `{key}=\"{value}\"`",
                word = self.text,
            )
        }))
    }
}

impl std::ops::Deref for Word {
    type Target = str;
    fn deref(&self) -> &str {
        &self.text
    }
}

impl std::fmt::Display for Word {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

/// A lexical token. `Word` carries already-unquoted text and its quotedness.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Token {
    Word(Word),
    Pipe,  // |
    Map,   // ..  (only as a whole, unquoted word)
    Open,  // (
    Close, // )
    Semi,  // ;
}

/// Tokenise a pipeline spec.
///
/// `|`, `(`, `)`, and `;` are operators that split even mid-word; `..` is an
/// operator only as a whole, unquoted word (a `..` inside a word like
/// `urn:x/../y` stays literal), since dots are common in IRIs while the others
/// are not. A `"…"` span keeps any of them — and whitespace — literal and is
/// removed from the resulting word (`"a | b"` is one `Word`); inside it `\"` is
/// a literal quote and `\\` a literal backslash, any other `\x` left as-is.
/// Quote a word to use any operator character, or a bare `..`, as literal data — or to
/// keep a `key="<iri>"` value text rather than a reference ([`Word::reference`]).
pub(crate) fn tokenize(spec: &str) -> Result<Vec<Token>, String> {
    let mut tokens = Vec::new();
    let mut word = String::new();
    let mut in_word = false; // started a word? distinguishes "" (a quoted empty) from no word
    let mut quoted = false; // did the current word include a quoted span? (then `..` is literal)
    let mut chars = spec.chars().peekable();

    // Finish the current word: a standalone unquoted `..` is the map operator,
    // anything else is a `Word`.
    let flush =
        |tokens: &mut Vec<Token>, word: &mut String, in_word: &mut bool, quoted: &mut bool| {
            if *in_word {
                if !*quoted && word == ".." {
                    tokens.push(Token::Map);
                    word.clear();
                } else {
                    tokens.push(Token::Word(Word {
                        text: std::mem::take(word),
                        quoted: *quoted,
                    }));
                }
                *in_word = false;
                *quoted = false;
            }
        };

    while let Some(c) = chars.next() {
        match c {
            '"' => {
                in_word = true;
                quoted = true;
                loop {
                    match chars.next() {
                        Some('\\') => match chars.next() {
                            Some(e @ ('"' | '\\')) => word.push(e),
                            Some(other) => {
                                word.push('\\');
                                word.push(other);
                            }
                            None => return Err("unterminated `\\` escape in quoted text".into()),
                        },
                        Some('"') => break,
                        Some(ch) => word.push(ch),
                        None => return Err("unterminated `\"` quote".into()),
                    }
                }
            }
            '|' | '(' | ')' | ';' => {
                flush(&mut tokens, &mut word, &mut in_word, &mut quoted);
                tokens.push(match c {
                    '|' => Token::Pipe,
                    '(' => Token::Open,
                    ')' => Token::Close,
                    _ => Token::Semi,
                });
            }
            c if c.is_whitespace() => flush(&mut tokens, &mut word, &mut in_word, &mut quoted),
            c => {
                in_word = true;
                word.push(c);
            }
        }
    }
    flush(&mut tokens, &mut word, &mut in_word, &mut quoted);
    Ok(tokens)
}

/// Parse a whole spec into a [`Pipeline`], rejecting trailing `)`/`;` that no
/// `(` opened.
pub(crate) fn parse_spec(spec: &str) -> Result<Pipeline, String> {
    let mut parser = Parser {
        tokens: tokenize(spec)?,
        pos: 0,
    };
    let pipeline = parser.parse_pipeline()?;
    // The engine quotes with `"…"` only. A `'…'` span is ordinary text, so an operator
    // inside it still splits — `query='SELECT …; …'` met the `;` (ledger #1166). Making
    // `'` a quote would break every positional value with an apostrophe in it, so the
    // grammar stays and the refusal says which quote it does honor.
    let hint = if spec.contains('\'') {
        " (the engine quotes with `\"…\"`, not `'…'`: write `key=\"a ; b\"` to keep an \
         operator literal)"
    } else {
        ""
    };
    match parser.peek() {
        None => Ok(pipeline),
        Some(Token::Close) => Err(format!("unmatched `)`{hint}")),
        Some(Token::Semi) => Err(format!("`;` outside a `( … )` fork{hint}")),
        Some(_) => Err("trailing input after the pipeline".to_string()),
    }
}

/// Recursive-descent parser over a [`tokenize`]d spec.
///
/// Grammar: `pipeline := stage ((`|` | `..`) stage)*`, `stage := `(` pipeline
/// (`;` pipeline)* `)` | word+`. A fork branch is a full pipeline, so forks and
/// connectors nest.
struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn parse_pipeline(&mut self) -> Result<Pipeline, String> {
        let first = self.parse_stage()?;
        let mut rest = Vec::new();
        while let Some(connector) = match self.peek() {
            Some(Token::Pipe) => Some(Connector::Pipe),
            Some(Token::Map) => Some(Connector::Map),
            _ => None,
        } {
            self.pos += 1;
            if self.at_stage_boundary() {
                return Err("empty pipeline stage (a stray connector?)".to_string());
            }
            rest.push(Step {
                connector,
                node: self.parse_stage()?,
            });
        }
        Ok(Pipeline { first, rest })
    }

    fn parse_stage(&mut self) -> Result<Node, String> {
        match self.peek() {
            Some(Token::Open) => {
                self.pos += 1;
                let mut branches = vec![self.parse_pipeline()?];
                while matches!(self.peek(), Some(Token::Semi)) {
                    self.pos += 1;
                    if self.at_stage_boundary() {
                        return Err("empty fork branch (a stray `;`?)".to_string());
                    }
                    branches.push(self.parse_pipeline()?);
                }
                match self.peek() {
                    Some(Token::Close) => {
                        self.pos += 1;
                        Ok(Node::Fork(branches))
                    }
                    _ => Err("unclosed `(` in a fork".to_string()),
                }
            }
            Some(Token::Word(_)) => {
                let mut words = Vec::new();
                while let Some(Token::Word(w)) = self.peek() {
                    words.push(w.clone());
                    self.pos += 1;
                }
                // A stage led by the bare keyword `sink` is a write-terminal:
                // `… | sink <iri> [key=value …]` sinks the piped value into `<iri>`.
                // (A source target is always a scheme'd IRI, never the bare word
                // `sink`, so this keyword can't shadow a real resource.)
                // Likewise `… | source <iri>` (or `src`) names the default verb outright:
                // the keyword goes, so the stage is `… | <iri>` (ledger #3171; it used to
                // stay the target and fail as the IRI `source`, "No scheme found").
                match words.first().map(|word| &**word) {
                    Some("sink") => Ok(Node::Sink(words.split_off(1))),
                    Some("source" | "src") => Ok(Node::Source(words.split_off(1))),
                    _ => Ok(Node::Source(words)),
                }
            }
            Some(Token::Close) => Err("empty fork branch or group `()`".to_string()),
            _ => Err("expected an IRI".to_string()),
        }
    }

    /// True when the next token can't begin a stage (end, a connector, or a fork
    /// delimiter) — used to catch a connector or `;` with nothing after it.
    fn at_stage_boundary(&self) -> bool {
        matches!(
            self.peek(),
            None | Some(Token::Pipe | Token::Map | Token::Semi | Token::Close)
        )
    }
}

pub(crate) fn parse_target(target: &str) -> Result<Iri, String> {
    if target.is_empty() {
        return Err("expected an IRI".to_string());
    }
    Iri::parse(target).map_err(|e| e.to_string())
}

// --- `trace` tree helpers ---------------------------------------------------

/// Collects the [`TraceEvent`]s the kernel reports during one traced resolution,
/// installed via [`Resolver::set_tracer`](ikigai_resolve::Resolver::set_tracer).
#[derive(Default)]
struct TraceCollector(Mutex<Vec<TraceEvent>>);

impl TraceCollector {
    /// Drain the recorded events.
    fn take(&self) -> Vec<TraceEvent> {
        std::mem::take(&mut *self.0.lock().expect("trace collector"))
    }
}

impl Tracer for TraceCollector {
    fn record(&self, event: TraceEvent) {
        self.0.lock().expect("trace collector").push(event);
    }
}

/// Render a node's authority for a trace line: `root` (full), `∅` (no scopes), or
/// the comma-joined scope set.
fn render_cap(cap: &Option<Vec<String>>) -> String {
    match cap {
        None => "root".to_string(),
        Some(scopes) if scopes.is_empty() => "∅".to_string(),
        Some(scopes) => scopes.join(","),
    }
}

/// Reconstruct the execution tree from span links. Show the answer on the last root with the
/// issued request's verb and target. An alias records the name it rewrote to, and an older
/// peer records no verb, so otherwise show it on the one root that could have answered, or on
/// a line of its own when several could.
fn render_trace_tree(
    events: &[TraceEvent],
    entries: &[ikigai_core::SpaceEntry],
    scoped: bool,
    defaults: bool,
    answer: Option<(&Representation, ikigai_core::Verb, &str)>,
    out: &mut Vec<String>,
) {
    // children[parent span] → child events; roots have no parent. Ordered by span
    // (issue order) so siblings read in the order the parent requested them.
    let mut children: BTreeMap<u64, Vec<&TraceEvent>> = BTreeMap::new();
    let mut roots: Vec<&TraceEvent> = Vec::new();
    for event in events {
        match event.parent {
            Some(parent) => children.entry(parent).or_default().push(event),
            None => roots.push(event),
        }
    }
    for kids in children.values_mut() {
        kids.sort_by_key(|event| event.span);
    }
    roots.sort_by_key(|event| event.span);
    let answer_span = answer.and_then(|(_, verb, target)| {
        let verb = match verb {
            ikigai_core::Verb::Source => "source",
            ikigai_core::Verb::Sink => "sink",
            ikigai_core::Verb::Exists => "exists",
            ikigai_core::Verb::Delete => "delete",
            ikigai_core::Verb::Meta => "meta",
        };
        let exact = roots
            .iter()
            .rev()
            .find(|event| event.target == target && trace_verb(event) == Some(verb));
        let mut possible = roots
            .iter()
            .filter(|event| trace_verb(event).is_none_or(|stated| stated == verb));
        let only = possible.next().filter(|_| possible.next().is_none());
        exact.or(only).map(|event| event.span)
    });
    let count = roots.len();
    for (idx, root) in roots.into_iter().enumerate() {
        render_trace_event(
            root,
            &children,
            entries,
            scoped,
            defaults,
            None,
            answer
                .filter(|_| Some(root.span) == answer_span)
                .map(|(repr, _, _)| repr),
            String::new(),
            true,
            idx + 1 == count,
            out,
        );
    }
    if answer_span.is_none() {
        if let Some((repr, _, _)) = answer {
            let text = String::from_utf8_lossy(&repr.bytes);
            out.push(format!("→ {}b  {}", repr.bytes.len(), preview_of(&text)));
        }
    }
}

fn trace_verb(event: &TraceEvent) -> Option<&str> {
    event
        .notes
        .iter()
        .find(|(key, _)| key == ikigai_core::VERB_NOTE)
        .map(|(_, value)| value.as_str())
}

/// Render one recorded invocation and recurse into the sub-requests it issued.
/// `prefix` carries the box-drawing for nested levels; `root_repr` annotates the
/// root with the assembled size and a preview (children carry no bytes).
#[allow(clippy::too_many_arguments)]
fn render_trace_event(
    event: &TraceEvent,
    children: &BTreeMap<u64, Vec<&TraceEvent>>,
    entries: &[ikigai_core::SpaceEntry],
    scoped: bool,
    defaults: bool,
    parent_cap: Option<&Option<Vec<String>>>,
    root_repr: Option<&Representation>,
    prefix: String,
    is_root: bool,
    is_last: bool,
    out: &mut Vec<String>,
) {
    let branch = if is_root {
        ""
    } else if is_last {
        "└─ "
    } else {
        "├─ "
    };
    let name = short_iri(&event.target);
    let label = match trace_verb(event) {
        Some(verb) if verb != "source" => format!("{verb} {name}"),
        _ => name,
    };
    let endpoint = Iri::parse(&event.target)
        .map(|iri| endpoint_name(entries, &iri))
        .unwrap_or_else(|_| "?".to_string());
    let cache = trace_outcome(event);
    let dur = match (event.started, event.ended) {
        (Some(start), Some(end)) => {
            format!("{}ms", end.as_millis().saturating_sub(start.as_millis()))
        }
        _ => "—".to_string(),
    };
    // Authority: a hop that *changed* it (an attenuation, or a mount clamp against a
    // remote principal) names the new scopes; a uniform node under a scoped session
    // is simply marked authorized; a root session stays uncluttered.
    // ★ A node the floor DENIED is marked `✗`, never `✓` (ledger #1157): `✓` meant
    // "capability unchanged from the parent", but beside a denial it read as
    // "authorized" — the one thing that node was not. An attenuated hop that was then
    // denied keeps its scopes, because which authority was refused is the diagnosis.
    let attenuated = match parent_cap {
        Some(parent) if parent != &event.capability => Some(render_cap(&event.capability)),
        _ => None,
    };
    let cap_note = match (attenuated, cache == "denied") {
        (Some(scopes), true) => format!(" · cap ↓ {scopes} ✗"),
        (None, true) => " · cap ✗".to_string(),
        (Some(scopes), false) => format!(" · cap ↓ {scopes}"),
        (None, false) if scoped => " · cap ✓".to_string(),
        (None, false) => String::new(),
    };
    // Facts the endpoint attached to its own span (`Invocation::trace_note`) —
    // e.g. the LLM facade's resolved model, or the HTTP client's redirect hops.
    // Defaulted inputs are opt-in: optional additions must not churn transcripts.
    let rendered: Vec<String> = event
        .notes
        .iter()
        .filter(|(key, _)| {
            key != ikigai_core::VERB_NOTE && (defaults || key != ikigai_core::DEFAULTED_NOTE)
        })
        .map(|(key, value)| format!("{key}={value}"))
        .collect();
    let notes = if rendered.is_empty() {
        String::new()
    } else {
        format!(" · {}", rendered.join(" "))
    };
    let mut line = format!(
        "{prefix}{branch}{label}   {endpoint} · {cache} · {} · {dur}{cap_note}{notes}",
        event.thread,
    );
    if let Some(repr) = root_repr {
        let text = String::from_utf8_lossy(&repr.bytes);
        line.push_str(&format!(
            "   → {}b  {}",
            repr.bytes.len(),
            preview_of(&text)
        ));
    }
    out.push(line);

    let kids = children.get(&event.span).map(Vec::as_slice).unwrap_or(&[]);
    let ext = if is_root {
        ""
    } else if is_last {
        "   "
    } else {
        "│  "
    };
    let child_prefix = format!("{prefix}{ext}");
    let count = kids.len();
    for (idx, kid) in kids.iter().enumerate() {
        render_trace_event(
            kid,
            children,
            entries,
            scoped,
            defaults,
            Some(&event.capability),
            None,
            child_prefix.clone(),
            false,
            idx + 1 == count,
            out,
        );
    }
}

/// The endpoint name bound to `iri` in `entries` — the most specific matching
/// pattern ([`naming_entry`](ikigai_resolve::naming_entry)), falling back to the
/// old literal-prefix scan for patterns that don't parse as templates (display
/// sugar like `urn:x[:{y}]`, which nothing can properly match).
///
/// Specificity is what makes NESTED routes come out right: `urn:repo:{repo}:pr:{n}`
/// matches `urn:repo:x:pr:12:explain` as surely as `urn:repo:{repo}:pr:{n}:explain`
/// does, and the prefix scan couldn't tell them apart at all (both start
/// `urn:repo:`), so a trace through a mount named the parent route for every child.
fn endpoint_name(entries: &[ikigai_core::SpaceEntry], iri: &Iri) -> String {
    if let Some(entry) = ikigai_resolve::naming_entry(entries, iri) {
        return entry.endpoint.clone();
    }
    let target = iri.as_str();
    if let Some(entry) = entries.iter().find(|entry| {
        entry.pattern.contains('{')
            && target.starts_with(entry.pattern.split('{').next().unwrap_or(""))
    }) {
        return entry.endpoint.clone();
    }
    "?".to_string()
}

/// A short, single-line preview of a representation's text.
fn preview_of(text: &str) -> String {
    let first: String = text
        .lines()
        .next()
        .unwrap_or("")
        .trim()
        .chars()
        .take(40)
        .collect();
    if text.lines().count() > 1 || first.chars().count() == 40 {
        format!("{first}…")
    } else {
        first
    }
}

/// The one line a picture answer prints in place of its bytes, or `None` when `media` is not a
/// picture. `show` draws SVG, so an SVG names it; any other image says how to keep the bytes.
fn picture_hint(media: &str, len: usize, spec: &str) -> Option<String> {
    let essence = media
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    if !essence.starts_with("image/") {
        return None;
    }
    let spec = spec.trim();
    Some(if essence == "image/svg+xml" {
        format!("a picture ({essence}, {len} bytes): `show {spec}` opens it; `ikigai -c 'source {spec}' > file.svg` keeps it")
    } else {
        format!("a picture ({essence}, {len} bytes), not printed here: `ikigai -c 'source {spec}' > file` keeps it, or pipe it into a `sink`")
    })
}

/// Truncate a long IRI for a tree label.
fn short_iri(iri: &str) -> String {
    if iri.chars().count() > 50 {
        let head: String = iri.chars().take(49).collect();
        format!("{head}…")
    } else {
        iri.to_string()
    }
}

/// The one word a trace node's outcome is (ledger #1063): what the kernel noted about the
/// invocation first, the cache second. A node that RAN and returned `Err` is `failed` (core
/// 0.1.92's [`FAILED_NOTE`](ikigai_core::FAILED_NOTE), paired with the error's kind, which the
/// notes show beside it); one the capability floor refused before it ran is `denied`, and one
/// past the nesting budget `refused`. Only then `cached` or `computed` — which is what every
/// failed node used to be called.
fn trace_outcome(event: &TraceEvent) -> &'static str {
    let noted = |key: &str| event.notes.iter().any(|(k, _)| k == key);
    if noted(ikigai_core::FAILED_NOTE) {
        "failed"
    } else if noted(ikigai_core::DENIED_NOTE) {
        "denied"
    } else if noted(ikigai_core::DEPTH_NOTE) {
        "refused"
    } else if event.cache_hit {
        "cached"
    } else {
        "computed"
    }
}

/// The one-word cache outcome.
fn cache_word(status: CacheStatus) -> &'static str {
    match status {
        CacheStatus::Hit => "cached",
        CacheStatus::Miss => "computed",
        CacheStatus::Uncacheable => "uncacheable",
    }
}

/// Whether an error is a capability denial, for the trace annotation. Every module
/// that runs its own capability check now returns the kernel's typed `Error::Denied`
/// (ikigai-fs 0.1.4, ikigai-repo 0.1.2, ikigai-http 0.1.4 all migrated), so this is
/// a purely structural match — the old "does not grant" text bridge is gone.
fn is_denial(error: &ikigai_core::Error) -> bool {
    matches!(error, ikigai_core::Error::Denied(_))
}

/// The refusal for a named argument given twice (ledger #387), in the typed
/// `InvalidArgument` display form every face shares.
///
/// A [`Request`] holds ONE value per name and `with_arg` is last-wins, so `graph=A graph=B`
/// used to reach the endpoint as `graph=B` with no word said: a join came back empty and
/// looked like an answer. Since core 0.1.105 a LIST argument (`ArgSpec::list`) is the one
/// repeatable argument, and [`join_named`] joins its repeats; any other repeat is refused
/// with this. Core's `ActionSpec::join_repeats` gives the same display form.
///
/// ```text
/// invalid argument `graph`: given twice; an argument takes one value, so name it once
/// ```
pub(crate) fn given_twice(name: &str) -> String {
    ikigai_core::Error::InvalidArgument {
        name: name.to_string(),
        detail: "given twice; an argument takes one value, so name it once".to_string(),
    }
    .to_string()
}

/// Refuse a reference whose name is also given another time, by value or by reference
/// (ledger #2508): an argument is given once, one way, and a reference has no joined form, so
/// even a list argument's repeat is refused when one of its values is a reference.
pub(crate) fn refuse_a_repeated_reference(
    words: &[(&str, &str)],
    references: &[(&str, Iri)],
) -> Result<(), String> {
    for (i, (name, _)) in references.iter().enumerate() {
        if words.iter().any(|(word, _)| word == name)
            || references[..i].iter().any(|(earlier, _)| earlier == name)
        {
            return Err(given_twice(name));
        }
    }
    Ok(())
}

/// The first name that appears twice in `names`, in order (ledger #387).
pub(crate) fn first_repeated<'a>(names: impl IntoIterator<Item = &'a str>) -> Option<&'a str> {
    let mut seen: Vec<&str> = Vec::new();
    for name in names {
        if seen.contains(&name) {
            return Some(name);
        }
        seen.push(name);
    }
    None
}

/// Split off the first whitespace-delimited token; trim the remainder.
/// Take one leading `key=value` argument off `tail` when `key` is declared —
/// quote-aware: `title="two words"` consumes the quoted span (with `\"` and
/// `\\` escapes) as ONE value, so multi-word values survive the sink/delete
/// grammar's word scanning. Returns `(key, value, rest)`; `None` when the next
/// word isn't a declared `key=` (the verbatim-content boundary) or a quote is
/// unterminated (the text then rides as content, where it's at least visible).
#[cfg(test)]
fn take_named_arg<'a>(tail: &'a str, declared: &[String]) -> Option<(&'a str, String, &'a str)> {
    take_named_arg_where(tail, |key| declared.iter().any(|name| name == key))
}

/// [`take_named_arg`] with the "is this key an argument?" rule given: an OPEN argument set
/// (ledger #1547) names any key.
fn take_named_arg_where(
    tail: &str,
    is_named: impl Fn(&str) -> bool,
) -> Option<(&str, String, &str)> {
    let (word, _) = split_first_word(tail);
    let (key, _) = word.split_once('=')?;
    if key.is_empty() || !is_named(key) {
        return None;
    }
    let after_eq = &tail[key.len() + 1..];
    if let Some(quoted) = after_eq.strip_prefix('"') {
        // An unterminated quote is not an argument — leave it for the content.
        let (value, after) = scan_quoted(quoted)?;
        Some((key, value, quoted[after..].trim_start()))
    } else {
        let (word, rest) = split_first_word(tail);
        Some((key, word[key.len() + 1..].to_string(), rest))
    }
}

/// Read a quoted span whose opening `"` has been stripped: the value up to the closing `"`,
/// and the byte index just past it. The tokenizer's rule: only `\"` and `\\` escape; any
/// other backslash is literal. `None` when the quote is unterminated (a trailing backslash
/// included).
fn scan_quoted(quoted: &str) -> Option<(String, usize)> {
    let mut value = String::new();
    let mut chars = quoted.char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '\\' => match chars.next() {
                Some((_, e @ ('"' | '\\'))) => value.push(e),
                Some((_, other)) => {
                    value.push('\\');
                    value.push(other);
                }
                None => return None,
            },
            '"' => return Some((value, i + 1)),
            ch => value.push(ch),
        }
    }
    None
}

/// The NARROW quote rule for a `sink` remainder (Brian's decision on ledger #1069): when
/// the WHOLE remainder is one quoted token — it opens with `"` and its first unescaped
/// closing `"` is its last character — answer the unquoted value, by the same rules as
/// `content="…"`. Anything else (`None`) stays verbatim: whitespace, JSON, Turtle, two
/// quoted words, a quote that does not close.
///
/// ```text
/// "a note"            → a note
/// "say \"hi\""        → say "hi"
/// "a" "b"             → verbatim
/// {"k": "v"}          → verbatim
/// ```
fn unquote_whole(remainder: &str) -> Option<String> {
    let quoted = remainder.strip_prefix('"')?;
    let (value, after) = scan_quoted(quoted)?;
    (after == quoted.len()).then_some(value)
}

/// What the `run` alias says after its answer, success or refusal: the command is `execute`
/// now (ledger #104), and the alias is kept for one release only.
const RUN_RENAMED: &str = "note: `run` is now `execute` (ledger #104); `run` still works in this \
                           release and is removed in the next";

/// The answer of `run`, the alias, with [`RUN_RENAMED`] as its last line.
fn renamed_to_execute(result: Result<String, String>) -> Result<String, String> {
    let note = |s: String| format!("{}\n{RUN_RENAMED}", s.trim_end_matches('\n'));
    result.map(note).map_err(note)
}

fn split_first_word(s: &str) -> (&str, &str) {
    match s.split_once(char::is_whitespace) {
        Some((head, tail)) => (head, tail.trim()),
        None => (s, ""),
    }
}

/// The text a panic carried, when it carried text (`panic!("…")` gives a `&str` or a
/// `String`); anything else is named as such.
fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(text) = panic.downcast_ref::<&str>() {
        (*text).to_string()
    } else if let Some(text) = panic.downcast_ref::<String>() {
        text.clone()
    } else {
        "a non-text panic payload".to_string()
    }
}

/// A target whose argument contract a line could not read (ledger #98), from
/// [`Engine::last_contract_notes`]. Its `Display` is the one-line note a front end shows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContractNote {
    /// The target whose `Meta as=application/json` failed.
    pub target: String,
    /// Why, as the kernel or the parser said it.
    pub reason: String,
}

impl std::fmt::Display for ContractNote {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "contract unavailable for {}: {} — arguments were routed without it (a piped or \
             positional value went to `in`; an undeclared key=value stayed text)",
            self.target, self.reason
        )
    }
}

/// A capability in words: `root (full authority)`, `empty (no scopes granted)`, or its
/// scopes joined by `, `.
fn summarize(capability: &Capability) -> String {
    match capability.scopes() {
        None => "root (full authority)".to_string(),
        Some(scopes) if scopes.is_empty() => "empty (no scopes granted)".to_string(),
        Some(scopes) => scopes.iter().cloned().collect::<Vec<_>>().join(", "),
    }
}

/// A scope a capability can hold: a `urn:cap:` IRI with something after the prefix.
fn is_cap_scope(scope: &str) -> bool {
    scope
        .strip_prefix("urn:cap:")
        .is_some_and(|rest| !rest.is_empty() && !rest.contains(char::is_whitespace))
}

/// Expand a `cap` scope word: `net-<host>` is shorthand for the full
/// `urn:cap:net:<host>` network scope; anything else is taken verbatim (so a full
/// `urn:cap:…` scope still works). Lets `cap net-example.com` narrow a session to
/// one host without typing the whole scope.
fn expand_cap_shorthand(word: &str) -> String {
    match word.strip_prefix("net-") {
        Some(host) if !host.is_empty() => format!("urn:cap:net:{host}"),
        _ => word.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use ikigai_core::{
        builtins, ArgSpec, EndpointSpace, Exact, FnEndpoint, Invocation, Kernel, MetaRenderer,
        ReprType, Representation, Rewrite, UriTemplate,
    };

    /// A minimal renderer that emits the description as JSON — what the embedded
    /// transport's renderer does, isolated here so engine tests don't depend on it.
    struct JsonRenderer;
    impl MetaRenderer for JsonRenderer {
        fn render(
            &self,
            description: &Description,
            _target: &ReprType,
        ) -> ikigai_core::Result<Representation> {
            Ok(Representation::new(
                ReprType::new("application/json"),
                serde_json::to_vec(description).expect("serialize description"),
            ))
        }
    }

    /// ★ The fixture names here are `urn:test:*`, deliberately, and should stay that way.
    ///
    /// They used to be `urn:fn:toUpper` / `urn:fn:reverseList`, which was a borrowed name:
    /// this crate has no `ikigai-fn` dependency (not even a dev-dependency) and never
    /// resolves fn's endpoints — every one of these binds `ikigai_core::builtins` and
    /// exists to exercise the GRAMMAR (pipes, forks, maps, quoting, cache identity), for
    /// which any name does. Wearing another namespace's name made them look like a
    /// contract with `ikigai-fn`, so they had to be re-read one by one when that namespace
    /// moved to `urn:iki:fn:`. Under `urn:test:` a rename over there cannot reach them.
    fn builtin_engine() -> Engine {
        let echo = UriTemplate::parse("urn:demo:echo/{message}").expect("valid template");
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:test:upper"), builtins::to_upper())
            .bind(echo, builtins::echo());
        Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ))
    }

    /// An engine over a write endpoint that declares a `url` argument and echoes
    /// the verb, `url`, and `content` it received — for testing sink/delete arg
    /// routing (named leading args vs verbatim content).
    fn write_engine() -> Engine {
        let endpoint = FnEndpoint::new("write", |inv: &Invocation<'_>| {
            let url = inv.inline_str("url").unwrap_or("");
            let content = inv.inline_str("content").unwrap_or("");
            Ok(Representation::new(
                ReprType::new("text/plain"),
                format!("{:?} url={url} content={content}", inv.request.verb).into_bytes(),
            ))
        })
        .with_description(
            Description::new("write")
                .verb(Verb::Sink)
                .verb(Verb::Delete)
                .input(ArgSpec::new("url").summary("the target URL"))
                .input(ArgSpec::new("content").summary("the body")),
        );
        Engine::new(Kernel::with_meta_renderer(
            Arc::new(EndpointSpace::new().bind(Exact::new("urn:test:write"), endpoint)),
            Arc::new(JsonRenderer),
        ))
    }

    /// A cooperative spawner: returns each task as its own completion future so the
    /// join drives them on the current thread — exercises the parallel fork/map path
    /// without real threads (the threaded version is verified live + in ikigai-scheduler).
    ///
    /// It answers `width() == Some(1)`, which is the honest number for this shape:
    /// nothing interleaves when the work inside blocks. (Core's `kernel.rs` has the same
    /// struct answering `None` — left that way deliberately, as the witness that an
    /// existing implementor compiles untouched. This one has no reason to lie.)
    struct InlineSpawner;
    impl ikigai_core::Spawner for InlineSpawner {
        fn spawn(&self, task: ikigai_core::BoxFuture<()>) -> ikigai_core::BoxFuture<()> {
            task
        }
        fn width(&self) -> Option<usize> {
            Some(1)
        }
    }

    /// A spawner that *declares* it carries `n` tasks at once while still running them
    /// inline, so a test can drive the width the engine reads without real threads.
    /// `width()` is a declaration by design — the kernel never drives the scheduler — so
    /// declaring it is exactly what a real pool does.
    struct WideSpawner(usize);
    impl ikigai_core::Spawner for WideSpawner {
        fn spawn(&self, task: ikigai_core::BoxFuture<()>) -> ikigai_core::BoxFuture<()> {
            task
        }
        fn width(&self) -> Option<usize> {
            Some(self.0)
        }
    }

    /// A spawner that cannot say how wide it is — an elastic or remote pool. Read as
    /// width 1, never as wide.
    struct UnknownSpawner;
    impl ikigai_core::Spawner for UnknownSpawner {
        fn spawn(&self, task: ikigai_core::BoxFuture<()>) -> ikigai_core::BoxFuture<()> {
            task
        }
    }

    /// An engine with toUpper, reverseList, a fixed `urn:test:list` (→ "a\nb"), and an
    /// injected spawner — so forks/maps over single sources take the parallel path.
    fn parallel_engine() -> Engine {
        let list = FnEndpoint::new("list", |_: &Invocation<'_>| {
            Ok(Representation::new(ReprType::new("text/plain"), b"a\nb".to_vec()).cacheable())
        });
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:test:upper"), builtins::to_upper())
            .bind(Exact::new("urn:test:reverse"), builtins::reverse_list())
            .bind(Exact::new("urn:test:list"), list);
        Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ))
        .with_spawner(Arc::new(InlineSpawner))
    }

    #[test]
    fn fork_over_a_spawner_resolves_each_branch() {
        // `( toUpper ; reverseList )` fed "a\nb" → "A\nB" then "b\na", joined.
        let out = output(
            parallel_engine().eval("source urn:test:list | ( urn:test:upper ; urn:test:reverse )"),
        )
        .unwrap();
        assert_eq!(out, "A\nB\nb\na");
    }

    /// ledger #85: one branch of a fan-out that PANICS (an endpoint bug) becomes that
    /// branch's error, never a panic of the whole invocation — the engine and its session
    /// survive, and the next line runs.
    #[test]
    fn a_panicking_branch_is_that_branchs_error() {
        let list = FnEndpoint::new("list", |_: &Invocation<'_>| {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                b"a\nb".to_vec(),
            ))
        });
        let boom = FnEndpoint::new("boom", |inv: &Invocation<'_>| {
            if inv.inline_str("in").ok() == Some("b") {
                panic!("an endpoint bug");
            }
            Ok(Representation::new(
                ReprType::new("text/plain"),
                b"ok".to_vec(),
            ))
        });
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:test:list"), list)
            .bind(Exact::new("urn:test:boom"), boom)
            .bind(Exact::new("urn:test:upper"), builtins::to_upper());
        let engine =
            Engine::new(Kernel::new(Arc::new(space))).with_spawner(Arc::new(InlineSpawner));
        let err = output(engine.eval("source urn:test:list .. urn:test:boom")).unwrap_err();
        assert!(
            err.contains("panicked") && err.contains("an endpoint bug"),
            "{err}"
        );
        // The session is intact.
        assert_eq!(
            output(engine.eval("source urn:test:list .. urn:test:upper")).unwrap(),
            "A\nB"
        );
    }

    /// …and a spawner that never runs a branch (drops the task) leaves its slot empty: an
    /// error naming the branch, not a panic.
    #[test]
    fn a_branch_the_spawner_never_ran_is_an_error() {
        struct Dropping;
        impl ikigai_core::Spawner for Dropping {
            fn spawn(&self, _task: ikigai_core::BoxFuture<()>) -> ikigai_core::BoxFuture<()> {
                Box::pin(async {})
            }
            fn width(&self) -> Option<usize> {
                Some(2)
            }
        }
        let engine = parallel_engine().with_spawner(Arc::new(Dropping));
        let err = output(engine.eval("source urn:test:list .. urn:test:upper")).unwrap_err();
        assert!(err.contains("never ran"), "{err}");
    }

    #[test]
    fn map_over_a_spawner_resolves_each_item() {
        // `.. toUpper` over the items a, b → A, B.
        let out = output(parallel_engine().eval("source urn:test:list .. urn:test:upper")).unwrap();
        assert_eq!(out, "A\nB");
    }

    // --- fan-out width routing ------------------------------------------------
    //
    // The engine knows how wide a fork/map is *before* it dispatches any of it, and how
    // wide the scheduler will let that run. These pin the three properties that make
    // acting on that number a win rather than a regression: it reaches the endpoints that
    // route on it, it stays off the cache key of the ones that don't, and it never
    // reports a concurrency the run will not achieve.

    /// A stand-in for `urn:llm:ask`: it routes on requirements, so it declares an
    /// **optional** `needs` (and `provider`) — the declaration the engine looks for — and
    /// echoes back whatever `needs` it was handed.
    fn ask_endpoint() -> FnEndpoint {
        FnEndpoint::new("ask", |inv: &Invocation<'_>| {
            let needs = inv.inline_str("needs").unwrap_or("none");
            let prompt = inv.inline_str("in").unwrap_or("");
            Ok(Representation::new(
                ReprType::new("text/plain"),
                format!("{prompt}:{needs}").into_bytes(),
            ))
        })
        .with_description(
            Description::new("ask")
                .verb(Verb::Source)
                .verb(Verb::Meta)
                .input(ArgSpec::new("provider").optional())
                .input(ArgSpec::new("needs").optional())
                .input(ArgSpec::new("in")),
        )
    }

    /// An ordinary cacheable endpoint — no requirements vocabulary at all, which is the
    /// overwhelming majority of the catalog. Its request identity must not move with the
    /// width of the construct it happens to be resolved inside.
    fn echo_endpoint() -> FnEndpoint {
        FnEndpoint::new("echo", |inv: &Invocation<'_>| {
            let value = inv.inline_str("in").unwrap_or("");
            Ok(
                Representation::new(ReprType::new("text/plain"), value.as_bytes().to_vec())
                    .cacheable(),
            )
        })
        .with_description(
            Description::new("echo")
                .verb(Verb::Source)
                .verb(Verb::Meta)
                .input(ArgSpec::new("in")),
        )
    }

    fn fixed_list(items: &'static str) -> FnEndpoint {
        FnEndpoint::new("items", move |_: &Invocation<'_>| {
            Ok(
                Representation::new(ReprType::new("text/plain"), items.as_bytes().to_vec())
                    .cacheable(),
            )
        })
    }

    /// An engine over the fan-out fixtures, on a spawner of the caller's choosing.
    fn fanout_engine(spawner: Arc<dyn Spawner>, width_routing: bool) -> Engine {
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:test:ask"), ask_endpoint())
            .bind(Exact::new("urn:test:echo"), echo_endpoint())
            .bind(Exact::new("urn:test:two"), fixed_list("a\nb"))
            .bind(Exact::new("urn:test:three"), fixed_list("a\nb\nc"))
            .bind(
                Exact::new("urn:test:ten"),
                fixed_list("a\nb\nc\nd\ne\nf\ng\nh\ni\nj"),
            );
        Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ))
        .with_spawner(spawner)
        .with_width_routing(width_routing)
    }

    /// The width reaches a routing target through `..` — the map builds its whole request
    /// vector first, so the item count is known before anything is dispatched.
    #[test]
    fn the_width_reaches_a_routing_target_from_a_map() {
        let engine = fanout_engine(Arc::new(WideSpawner(8)), true);
        let out = output(engine.eval("source urn:test:three .. urn:test:ask")).unwrap();
        assert_eq!(out, "a:batchAt<=3\nb:batchAt<=3\nc:batchAt<=3");
    }

    /// ...and through a fork, the other construct that reaches `run_parallel`.
    #[test]
    fn the_width_reaches_a_routing_target_from_a_fork() {
        let engine = fanout_engine(Arc::new(WideSpawner(8)), true);
        let out =
            output(engine.eval("source urn:test:two | ( urn:test:ask ; urn:test:ask )")).unwrap();
        assert_eq!(out.matches("batchAt<=2").count(), 2, "{out}");
    }

    /// ★ The property the whole design turns on: **the width never enters request
    /// identity for an endpoint that does not route on it.**
    ///
    /// The kernel caches on request id ⊕ capability fingerprint. Had the hint ridden on
    /// every fanned-out request, the same resource resolved inside a 3-wide map and a
    /// 10-wide map would be two cache entries — a miss manufactured out of nothing, on
    /// every cacheable endpoint reached through `..` or a fork. So: resolve `urn:test:echo`
    /// over three items, then over ten whose first three are the same, **with width
    /// routing ON**, and the repeated three must come back cached.
    #[test]
    fn a_cacheable_resource_hits_cache_across_two_fan_out_widths() {
        let engine = fanout_engine(Arc::new(WideSpawner(16)), true);

        let first = entry(engine.eval("source urn:test:three .. urn:test:echo"));
        assert_eq!(
            first.cache.label().as_deref(),
            Some("4 computed"),
            "cold: the list plus its three items"
        );
        assert_eq!(engine.last_fan_out().unwrap().effective, 3);

        let second = entry(engine.eval("source urn:test:ten .. urn:test:echo"));
        assert_eq!(engine.last_fan_out().unwrap().effective, 10, "a wider run");
        assert_eq!(
            second.cache.label().as_deref(),
            Some("3 cached · 8 computed"),
            "a, b and c are the SAME requests at width 10 as at width 3"
        );
    }

    /// The default host is `single`, which does not spawn: it hands back an inline future
    /// polled on one thread, and the native HTTP transport blocks that thread. Ten
    /// branches there are one wide, and saying otherwise would route a serialized run to a
    /// batching backend — measured ~1.8x SLOWER.
    #[test]
    fn an_inline_scheduler_is_one_wide_however_many_branches() {
        let engine = fanout_engine(Arc::new(InlineSpawner), true);
        let out = output(engine.eval("source urn:test:ten .. urn:test:ask")).unwrap();
        let fan_out = engine.last_fan_out().unwrap();
        assert_eq!((fan_out.nominal, fan_out.effective), (10, 1));
        assert_eq!(fan_out.hint, None, "width 1 asks for nothing");
        assert!(out.starts_with("a:none"), "{out}");
    }

    /// An executor that cannot say how wide it is reads as ONE, never as wide. Unknown is
    /// not a shorthand for small, but the two guesses are not symmetric: guessing wide
    /// runs a serialized workload on the batching backend, and guessing narrow only
    /// declines an optimization.
    #[test]
    fn an_unknown_scheduler_width_is_treated_as_one() {
        let engine = fanout_engine(Arc::new(UnknownSpawner), true);
        let out = output(engine.eval("source urn:test:ten .. urn:test:ask")).unwrap();
        assert_eq!(engine.last_fan_out().unwrap().effective, 1);
        assert!(out.starts_with("a:none"), "{out}");
    }

    /// A pool bounds the fan-out and the fan-out bounds the pool — the width reported is
    /// the one the run reaches, not the one either side would allow alone.
    #[test]
    fn a_pool_width_and_the_branch_count_bound_each_other() {
        let narrow = fanout_engine(Arc::new(WideSpawner(4)), true);
        output(narrow.eval("source urn:test:ten .. urn:test:ask")).unwrap();
        assert_eq!(narrow.last_fan_out().unwrap().effective, 4, "pool-bound");

        let wide = fanout_engine(Arc::new(WideSpawner(16)), true);
        let out = output(wide.eval("source urn:test:ten .. urn:test:ask")).unwrap();
        assert_eq!(wide.last_fan_out().unwrap().effective, 10, "fan-out-bound");
        assert!(out.starts_with("a:batchAt<=10"), "{out}");
    }

    /// A multi-stage branch cannot be spawned — `single_source_branches` sends the whole
    /// fork down the sequential loop — so its width is 1 by definition, and it is reported
    /// as 1. Naming the branch count here would promise a concurrency the run never has.
    #[test]
    fn a_multi_stage_branch_reports_width_one() {
        let engine = fanout_engine(Arc::new(WideSpawner(16)), true);
        let out = output(
            engine.eval("source urn:test:two | ( urn:test:echo | urn:test:echo ; urn:test:ask )"),
        )
        .unwrap();
        let fan_out = engine.last_fan_out().unwrap();
        assert_eq!((fan_out.nominal, fan_out.effective), (2, 1));
        assert_eq!(fan_out.hint, None);
        assert!(out.ends_with("a\nb:none"), "no hint reached the ask: {out}");
    }

    /// With the switch off — the default — the requests that reach the kernel are the
    /// requests that reached it before this existed.
    #[test]
    fn with_the_switch_off_nothing_is_appended() {
        let engine = fanout_engine(Arc::new(WideSpawner(8)), false);
        let out = output(engine.eval("source urn:test:three .. urn:test:ask")).unwrap();
        assert_eq!(out, "a:none\nb:none\nc:none");
        // The fan-out is still *reported* — observability is not the opt-in half.
        let fan_out = engine.last_fan_out().unwrap();
        assert_eq!(
            (fan_out.nominal, fan_out.effective, fan_out.hint),
            (3, 3, None)
        );
    }

    /// Explicit routing outranks the automatic kind, both spellings. `ikigai-browse` keys
    /// a durable explanation archive on model identity, so an automatic override of a
    /// caller's own choice would write width-dependent nondeterminism into a store.
    #[test]
    fn an_explicit_provider_or_needs_outranks_the_automatic_hint() {
        let engine = fanout_engine(Arc::new(WideSpawner(8)), true);

        let their_needs =
            output(engine.eval("source urn:test:three .. urn:test:ask needs=vision")).unwrap();
        assert_eq!(their_needs, "a:vision\nb:vision\nc:vision");

        let their_provider =
            output(engine.eval("source urn:test:three .. urn:test:ask provider=ollama")).unwrap();
        assert_eq!(their_provider, "a:none\nb:none\nc:none");
    }

    /// `needs=` is a HARD filter and a no-match is a LOUD error, so a hint nothing
    /// satisfies must not break a pipeline that would otherwise have worked: the request
    /// is re-issued without the term.
    #[test]
    fn a_no_match_on_the_automatic_hint_retries_without_it() {
        let picky = FnEndpoint::new("picky", |inv: &Invocation<'_>| {
            match inv.inline_str("needs") {
                Ok(needs) => Err(ikigai_core::Error::Endpoint(format!(
                    "urn:test:picky: no configured backend satisfies `{needs}` (providers: solo)"
                ))),
                Err(_) => Ok(Representation::new(
                    ReprType::new("text/plain"),
                    b"served".to_vec(),
                )),
            }
        })
        .with_description(
            Description::new("picky")
                .verb(Verb::Source)
                .verb(Verb::Meta)
                .input(ArgSpec::new("needs").optional())
                .input(ArgSpec::new("in")),
        );
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:test:picky"), picky)
            .bind(Exact::new("urn:test:three"), fixed_list("a\nb\nc"));
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ))
        .with_spawner(Arc::new(WideSpawner(8)))
        .with_width_routing(true);

        let out = output(engine.eval("source urn:test:three .. urn:test:picky")).unwrap();
        assert_eq!(out, "served\nserved\nserved");
    }

    /// ...but a failure that is not the hint's fault is NOT retried. Re-issuing on any
    /// error would double the cost of every genuine failure, and an LLM call is the
    /// expensive kind.
    #[test]
    fn an_unrelated_failure_is_not_retried() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static CALLS: AtomicUsize = AtomicUsize::new(0);
        CALLS.store(0, Ordering::SeqCst);
        let broken = FnEndpoint::new("broken", |_: &Invocation<'_>| {
            CALLS.fetch_add(1, Ordering::SeqCst);
            Err(ikigai_core::Error::Endpoint("boom".to_string()))
        })
        .with_description(
            Description::new("broken")
                .verb(Verb::Source)
                .verb(Verb::Meta)
                .input(ArgSpec::new("needs").optional())
                .input(ArgSpec::new("in")),
        );
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:test:broken"), broken)
            .bind(Exact::new("urn:test:three"), fixed_list("a\nb\nc"));
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ))
        .with_spawner(Arc::new(WideSpawner(8)))
        .with_width_routing(true);

        let err = output(engine.eval("source urn:test:three .. urn:test:broken")).unwrap_err();
        assert!(err.contains("boom"), "{err}");
        assert_eq!(CALLS.load(Ordering::SeqCst), 3, "one attempt per item");
    }

    // --- unresolved-name suggestions (see `crate::suggest`) --------------------

    /// The wiring, not the rule: an unresolved name whose leaf IS bound elsewhere
    /// comes back with the suggestion hung under the message, indented to clear the
    /// `error: ` prefix each face writes.
    #[test]
    fn an_unresolved_name_names_the_near_binding_that_is_bound() {
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:fn:toUpper"), echo_endpoint())
            .bind(Exact::new("urn:test:three"), fixed_list("a\nb\nc"));
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ));
        let err = output(engine.eval("source urn:iki:fn:toUpper hi")).unwrap_err();
        assert_eq!(
            err,
            "no endpoint resolved for urn:iki:fn:toUpper\n       \
             did you mean `urn:fn:toUpper`? (bound here)"
        );
    }

    /// The regression that matters more: with nothing near, the message must be
    /// BYTE-IDENTICAL to the typed error's own words. A suggestion that fires on
    /// everything is noise, and noise on an error path teaches people to stop
    /// reading errors.
    #[test]
    fn an_unresolved_name_with_nothing_near_is_unchanged() {
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:fn:toUpper"), echo_endpoint())
            .bind(Exact::new("urn:test:three"), fixed_list("a\nb\nc"));
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ));
        let err = output(engine.eval("source urn:iki:fn:sideways hi")).unwrap_err();
        let bare =
            ikigai_core::Error::Unresolved(Iri::parse("urn:iki:fn:sideways").unwrap()).to_string();
        assert_eq!(err, bare);
        assert!(
            !err.contains('\n'),
            "the bare message stays one line: {err:?}"
        );
    }

    /// A resolver that cannot enumerate (a remote space, a rewrite) has no catalog to
    /// consult, and must degrade to the bare message rather than to a panic or a guess.
    #[test]
    fn a_space_that_cannot_enumerate_still_prints_the_bare_message() {
        struct Opaque;
        impl ikigai_core::Space for Opaque {
            fn resolve(
                &self,
                _request: &Request,
                _scope: &ikigai_core::Scope,
            ) -> ikigai_core::Resolution {
                ikigai_core::Resolution::Miss
            }
        }
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(Opaque),
            Arc::new(JsonRenderer),
        ));
        let err = output(engine.eval("source urn:iki:fn:toUpper hi")).unwrap_err();
        assert_eq!(err, "no endpoint resolved for urn:iki:fn:toUpper");
    }

    /// A host that named its build says it under an unresolved name (ledger #288), after
    /// the near-name suggestion, whether or not there is one — and an engine that named none
    /// is unchanged (the two tests above).
    #[test]
    fn an_unresolved_name_names_the_host_build_and_its_upgrade() {
        let broken = FnEndpoint::new("broken", |_inv: &Invocation<'_>| {
            Err(ikigai_core::Error::Endpoint("boom".to_string()))
        });
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:fn:toUpper"), echo_endpoint())
            .bind(Exact::new("urn:test:broken"), broken);
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ))
        .with_host_build("ikigai 9.9.9", "cargo install --locked ikigai-cli");
        let build = "       this host is ikigai 9.9.9, and it binds no such name\n       \
                     a newer release may bind it; if a release newer than this build is \
                     available: cargo install --locked ikigai-cli";
        let err = output(engine.eval("source urn:iki:fn:toUpper hi")).unwrap_err();
        assert_eq!(
            err,
            format!(
                "no endpoint resolved for urn:iki:fn:toUpper\n       \
                 did you mean `urn:fn:toUpper`? (bound here)\n{build}"
            )
        );
        let err = output(engine.eval("source urn:iki:fn:sideways hi")).unwrap_err();
        assert_eq!(
            err,
            format!("no endpoint resolved for urn:iki:fn:sideways\n{build}")
        );
        // Only under an unresolved name: another failure is left as it is.
        let err = output(engine.eval("source urn:test:broken")).unwrap_err();
        assert!(
            err.contains("boom") && !err.contains("this host is"),
            "{err}"
        );
    }

    /// The fan-out path stringifies its branch errors on the REPL thread, after the
    /// join — so a mapped stage gets the same suggestion the single-request path does.
    #[test]
    fn a_fanned_out_branch_gets_the_suggestion_too() {
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:fn:toUpper"), echo_endpoint())
            .bind(Exact::new("urn:test:three"), fixed_list("a\nb\nc"));
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ))
        .with_spawner(Arc::new(InlineSpawner));
        let err = output(engine.eval("source urn:test:three .. urn:iki:fn:toUpper")).unwrap_err();
        assert_eq!(
            err,
            "no endpoint resolved for urn:iki:fn:toUpper\n       \
             did you mean `urn:fn:toUpper`? (bound here)"
        );
    }

    /// `trace` is the other place a person hunts for a name, and it already holds the
    /// catalog — so the hint costs it nothing.
    #[test]
    fn trace_hangs_the_suggestion_under_the_failing_row() {
        let space = EndpointSpace::new().bind(Exact::new("urn:fn:toUpper"), echo_endpoint());
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ));
        let out = output(engine.eval("trace urn:iki:fn:toUpper")).unwrap();
        assert!(
            out.contains("did you mean `urn:fn:toUpper`? (bound here)"),
            "{out}"
        );
        // …and stays quiet when nothing is near.
        let out = output(engine.eval("trace urn:iki:fn:sideways")).unwrap();
        assert!(!out.contains("did you mean"), "{out}");
    }

    // --- argument help on a typed argument refusal (ledger #1499) ---------------

    /// A Source endpoint with one required `content` (so it is where a pipe or a
    /// positional value lands) beside an optional `base`, refusing the way the modules
    /// converted to typed errors do: `MissingArgument`, whose own words name only the
    /// argument.
    fn needs_content_endpoint() -> FnEndpoint {
        FnEndpoint::new("needs", |inv: &Invocation<'_>| {
            let content = inv.inline_str("content")?;
            Ok(Representation::new(
                ReprType::new("text/plain"),
                content.as_bytes().to_vec(),
            ))
        })
        .with_description(
            Description::new("needs")
                .verb(Verb::Source)
                .verb(Verb::Meta)
                .input(ArgSpec::new("content").summary("the Turtle to read"))
                .input(ArgSpec::new("base").optional().summary("the base IRI")),
        )
    }

    /// Two required inputs, so with both unnamed neither is the pipe's (a value would be
    /// ambiguous), plus an enumerated optional `mode` that refuses an unknown value with a
    /// typed `InvalidArgument`.
    fn pair_endpoint() -> FnEndpoint {
        FnEndpoint::new("pair", |inv: &Invocation<'_>| {
            let graph = inv.inline_str("graph")?;
            let query = inv.inline_str("query")?;
            if let Ok(mode) = inv.inline_str("mode") {
                if mode != "fast" && mode != "exact" {
                    return Err(ikigai_core::Error::InvalidArgument {
                        name: "mode".to_string(),
                        detail: format!("expected fast or exact, not {mode}"),
                    });
                }
            }
            Ok(Representation::new(
                ReprType::new("text/plain"),
                format!("{graph}:{query}").into_bytes(),
            ))
        })
        .with_description(
            Description::new("pair")
                .verb(Verb::Source)
                .verb(Verb::Meta)
                .input(ArgSpec::new("graph").summary("the named graph to query"))
                .input(ArgSpec::new("query").summary("the SPARQL SELECT"))
                .input(
                    ArgSpec::new("mode")
                        .optional()
                        .one_of(["fast", "exact"])
                        .summary("how hard to try"),
                ),
        )
    }

    /// A Sink that treats an empty body as no body at all, as a store does: a bare
    /// `sink <iri>` sends an empty `content`, so this is what makes the refusal reach a
    /// person who typed it with nothing after it.
    fn store_endpoint() -> FnEndpoint {
        FnEndpoint::new("store", |inv: &Invocation<'_>| {
            match inv.inline_str("content") {
                Ok(body) if !body.is_empty() => Ok(Representation::new(
                    ReprType::new("text/plain"),
                    b"stored".to_vec(),
                )),
                _ => Err(ikigai_core::Error::MissingArgument("content".to_string())),
            }
        })
        .with_description(
            Description::new("store")
                .verb(Verb::Sink)
                .verb(Verb::Meta)
                .input(ArgSpec::new("content").summary("the Turtle to store")),
        )
    }

    fn argument_help_engine() -> Engine {
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:test:needs"), needs_content_endpoint())
            .bind(Exact::new("urn:test:pair"), pair_endpoint())
            .bind(Exact::new("urn:test:store"), store_endpoint())
            .bind(Exact::new("urn:test:three"), fixed_list("a\nb\nc"));
        Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ))
        .with_spawner(Arc::new(InlineSpawner))
    }

    /// The case ledger #1499 is about: the missing input is the one a pipe or a
    /// positional value would fill, so the refusal says what it is and how to give it.
    /// The typed error's own words stay FIRST and unchanged, so a script matching them
    /// still matches.
    #[test]
    fn a_missing_pipe_target_names_its_summary_and_how_to_give_it() {
        let err = output(argument_help_engine().eval("source urn:test:needs")).unwrap_err();
        assert_eq!(
            err,
            "missing required argument `content`\n       \
             `content`: the Turtle to read\n       \
             pipe a value in or pass content=…"
        );
        assert!(err.starts_with(&ikigai_core::Error::MissingArgument("content".into()).to_string()));
    }

    /// A missing input that a value would NOT fill (two required inputs are unnamed, so a
    /// value would be ambiguous) gets its summary and no pipe hint: the hint would send
    /// the person to an "accepts multiple arguments" refusal.
    #[test]
    fn a_missing_argument_that_is_not_the_pipe_target_gets_its_summary_only() {
        let err = output(argument_help_engine().eval("source urn:test:pair")).unwrap_err();
        assert_eq!(
            err,
            "missing required argument `graph`\n       \
             `graph`: the named graph to query"
        );
    }

    /// An invalid value names the input and, for an enumeration, what it accepts. Never
    /// the pipe hint: the argument WAS given.
    #[test]
    fn an_invalid_argument_names_its_summary_and_accepted_values() {
        let err =
            output(argument_help_engine().eval("source urn:test:pair graph=g query=q mode=slow"))
                .unwrap_err();
        assert_eq!(
            err,
            "invalid argument `mode`: expected fast or exact, not slow\n       \
             `mode`: how hard to try (one of: fast, exact)"
        );
    }

    /// A sink's piped or trailing value always lands in `content`, so a missing
    /// `content` on a Sink is the pipe's.
    #[test]
    fn a_sink_missing_its_content_names_the_pipe() {
        let err = output(argument_help_engine().eval("sink urn:test:store")).unwrap_err();
        assert_eq!(
            err,
            "missing required argument `content`\n       \
             `content`: the Turtle to store\n       \
             pipe a value in or pass content=…"
        );
    }

    /// The fan-out path renders its branch errors after the join, and gets the same help.
    #[test]
    fn a_fanned_out_branch_gets_the_argument_help_too() {
        let err = output(
            argument_help_engine().eval("source urn:test:three .. urn:test:pair graph=g mode=slow"),
        )
        .unwrap_err();
        assert_eq!(
            err,
            "invalid argument `mode`: expected fast or exact, not slow\n       \
             `mode`: how hard to try (one of: fast, exact)"
        );
    }

    /// No JSON Meta renderer means no contract to read: the refusal is the typed error's
    /// own words, byte for byte, and asking for the contract on the error path leaves no
    /// contract note behind (the line itself never needed one).
    #[test]
    fn without_a_json_contract_a_missing_argument_is_the_bare_message() {
        let space =
            EndpointSpace::new().bind(Exact::new("urn:test:needs"), needs_content_endpoint());
        let engine = Engine::new(Kernel::new(Arc::new(space)));
        let err = output(engine.eval("source urn:test:needs")).unwrap_err();
        assert_eq!(
            err,
            ikigai_core::Error::MissingArgument("content".into()).to_string()
        );
        assert!(engine.last_contract_notes().is_empty());
    }

    fn output(action: Action) -> Result<String, String> {
        match action {
            Action::Output(entry) => entry.result,
            _ => panic!("expected Action::Output"),
        }
    }

    fn entry(action: Action) -> Entry {
        match action {
            Action::Output(entry) => entry,
            _ => panic!("expected Action::Output"),
        }
    }

    /// An engine with a stand-in `urn:lisp:eval` that echoes its `in` argument — so a
    /// test can prove `eval_lisp` routes the whole buffer there (as `in`) without
    /// pulling in the real Steel interpreter.
    fn lisp_echo_engine() -> Engine {
        let eval = FnEndpoint::new("lisp-eval", |inv: &Invocation<'_>| {
            let src = inv.inline_str("in")?;
            Ok(Representation::new(
                ReprType::new("text/plain"),
                format!("evaluated: {src}").into_bytes(),
            ))
        })
        .with_description(
            Description::new("lisp-eval")
                .verb(Verb::Source)
                .verb(Verb::Meta)
                .input(ArgSpec::new("in").summary("the program"))
                .output("text/plain"),
        );
        Engine::new(Kernel::with_meta_renderer(
            Arc::new(EndpointSpace::new().bind(Exact::new("urn:lisp:eval"), eval)),
            Arc::new(JsonRenderer),
        ))
    }

    fn test_clock_space() -> EndpointSpace {
        let clock = FnEndpoint::new("clock", |_: &Invocation<'_>| {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                b"now".to_vec(),
            ))
        })
        .with_description(
            Description::new("clock")
                .verb(Verb::Source)
                .output("text/plain"),
        );
        EndpointSpace::new().bind(Exact::new("urn:time:now"), clock)
    }

    #[test]
    fn background_read_does_not_enter_lisp_buffer() {
        let engine = lisp_echo_engine();
        engine.eval(":lisp");
        engine.eval_background("source urn:time:now");
        engine.eval("(define (twice n) (+ n n))");
        engine.eval("(twice 3)");
        assert_eq!(
            output(engine.eval("")).unwrap(),
            "evaluated: (define (twice n) (+ n n))\n(twice 3)"
        );
    }

    #[test]
    fn background_read_matches_eval_and_preserves_mode() {
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(ikigai_core::Fallback::new(vec![
                Arc::new(test_clock_space()),
                Arc::new(ikigai_lisp::space()),
            ])),
            Arc::new(JsonRenderer),
        ));
        assert_eq!(
            output(engine.eval_background("source urn:time:now")).unwrap(),
            "now"
        );
        assert_eq!(
            output(block_on(
                engine.eval_background_async("source urn:time:now")
            )),
            output(engine.eval("source urn:time:now"))
        );
        assert!(matches!(engine.eval_background(":lisp"), Action::Noop));
        assert_eq!(output(engine.eval("(+ 1 2)")).unwrap().trim(), "3");
        engine.eval(":lisp");
        assert_eq!(
            output(engine.eval_background("source urn:time:now")).unwrap(),
            "now"
        );
        engine.eval("(define (twice n) (+ n n))");
        assert!(matches!(engine.eval_background(":lisp"), Action::Noop));
        assert!(matches!(engine.eval_background(":end"), Action::Noop));
        assert!(matches!(engine.eval_background(""), Action::Noop));
        engine.eval("(twice 3)");
        assert_eq!(output(engine.eval("")).unwrap().trim(), "6");
    }

    #[test]
    fn eval_lisp_routes_the_whole_buffer_to_urn_lisp_eval() {
        let engine = lisp_echo_engine();
        // A multi-line program that does NOT begin with `(` (a leading comment). The
        // single-line paren-sniff would miss it, but `eval_lisp` routes it straight to
        // the Lisp endpoint with the whole buffer as the `in` argument.
        let src = "; a scratch program\n(define x 1)\n(+ x 2)";
        let out = match engine.eval_lisp(src) {
            Action::Output(entry) => entry.result.unwrap(),
            _ => panic!("expected Action::Output"),
        };
        assert_eq!(out, format!("evaluated: {src}"));
    }

    #[test]
    fn eval_lisp_on_an_empty_buffer_is_a_noop() {
        assert!(matches!(
            lisp_echo_engine().eval_lisp("   \n  "),
            Action::Noop
        ));
    }

    /// The deferred reader must not run unless a content-less `sink` asks.
    ///
    /// The regression: the CLI read stdin to EOF BEFORE running any command, which blocks
    /// forever when stdin is a non-TTY that never closes (an inherited pipe from an editor,
    /// a harness, launchd). `ikigai -c 'source …' > file` hung waiting for input no command
    /// wanted.
    #[test]
    fn a_deferred_piped_input_is_not_read_unless_a_sink_needs_it() {
        use std::cell::Cell;
        use std::rc::Rc;

        let echo = FnEndpoint::new("echo", |inv: &Invocation<'_>| {
            let body = inv.inline_str("content").unwrap_or("");
            Ok(Representation::new(
                ReprType::new("text/plain"),
                format!("stored:{body}").into_bytes(),
            ))
        })
        .with_description(
            Description::new("echo")
                .verb(Verb::Sink)
                .input(ArgSpec::new("content").summary("the body"))
                .output("text/plain"),
        );
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(EndpointSpace::new().bind(Exact::new("urn:echo"), echo)),
            Arc::new(JsonRenderer),
        ));
        let run = |e: &Engine, cmd: &str| match e.eval(cmd) {
            Action::Output(entry) => entry.result.unwrap(),
            _ => panic!("expected Action::Output"),
        };

        let read = Rc::new(Cell::new(false));
        let flag = Rc::clone(&read);
        engine.set_piped_input_with(move || {
            flag.set(true);
            b"deferred".to_vec()
        });

        // A `sink` WITH content never touches the pipe...
        assert_eq!(run(&engine, "sink urn:echo typed"), "stored:typed");
        assert!(
            !read.get(),
            "nothing asked for stdin yet — reading it here is the hang"
        );

        // ...and only a content-less one does.
        assert_eq!(run(&engine, "sink urn:echo"), "stored:deferred");
        assert!(read.get(), "the sink asked, so the read happened");
    }

    #[test]
    fn a_content_less_sink_reads_the_one_shot_piped_input() {
        // A sink that echoes its `content` back, so a test can see what reached it.
        let echo = FnEndpoint::new("echo", |inv: &Invocation<'_>| {
            let body = inv.inline_str("content").unwrap_or("");
            Ok(Representation::new(
                ReprType::new("text/plain"),
                format!("stored:{body}").into_bytes(),
            ))
        })
        .with_description(
            Description::new("echo")
                .verb(Verb::Sink)
                .input(ArgSpec::new("content").summary("the body"))
                .output("text/plain"),
        );
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(EndpointSpace::new().bind(Exact::new("urn:echo"), echo)),
            Arc::new(JsonRenderer),
        ));
        let run = |e: &Engine, cmd: &str| match e.eval(cmd) {
            Action::Output(entry) => entry.result.unwrap(),
            _ => panic!("expected Action::Output"),
        };
        engine.set_piped_input(b"s3cr3t".to_vec());
        // A content-less `sink` reads the piped payload as its content — the value never on
        // the command line.
        assert_eq!(run(&engine, "sink urn:echo"), "stored:s3cr3t");
        // Consumed after one write: a second content-less sink gets nothing.
        assert_eq!(run(&engine, "sink urn:echo"), "stored:");
        // An explicit command-line content is used verbatim and does NOT touch the pipe.
        engine.set_piped_input(b"piped".to_vec());
        assert_eq!(run(&engine, "sink urn:echo typed"), "stored:typed");
        assert_eq!(run(&engine, "sink urn:echo"), "stored:piped");
    }

    /// A `graph-select`-shaped read: `graph` and `query` REQUIRED, `bindings` optional —
    /// the contract of `urn:iki:store:graph-select` that ledger #1166 was filed against.
    fn select_kernel() -> Kernel {
        let select = FnEndpoint::new("select", |inv: &Invocation<'_>| {
            let graph = inv.inline_str("graph").unwrap_or("-");
            let query = inv.inline_str("query").unwrap_or("-");
            Ok(Representation::new(
                ReprType::new("text/plain"),
                format!("graph={graph} query={query}").into_bytes(),
            ))
        })
        .with_description(
            Description::new("select")
                .verb(Verb::Source)
                .input(ArgSpec::new("graph").summary("the graphs"))
                .input(ArgSpec::new("query").summary("a SELECT"))
                .input(ArgSpec::new("bindings").summary("values").optional())
                .output("text/plain"),
        );
        let lenient = FnEndpoint::new("lenient", |inv: &Invocation<'_>| {
            let note = inv.inline_str("note").unwrap_or("none");
            Ok(Representation::new(
                ReprType::new("text/plain"),
                format!("note={note}").into_bytes(),
            ))
        })
        .with_description(
            Description::new("lenient")
                .verb(Verb::Source)
                .input(ArgSpec::new("note").summary("optional").optional())
                .output("text/plain"),
        );
        Kernel::with_meta_renderer(
            Arc::new(
                EndpointSpace::new()
                    .bind(Exact::new("urn:test:select"), select)
                    .bind(Exact::new("urn:test:lenient"), lenient)
                    .bind(Exact::new("urn:test:upper"), builtins::to_upper()),
            ),
            Arc::new(JsonRenderer),
        )
    }

    /// ledger #1166, reproduced: `cat q.rq | ikigai -c 'source …:graph-select graph=G'`
    /// failed with "missing required argument `query`". The routing rule was right — a
    /// positional value filled `query` — but a batch's stdin reached only a `sink`. Now it
    /// fills a `source` stage's one REQUIRED argument left unnamed, on a local kernel with
    /// a JSON Meta renderer and through a MOUNT (the contract must cross it to route).
    #[test]
    fn a_batch_stdin_fills_the_one_required_argument_of_a_source() {
        let run = |e: &Engine, cmd: &str| match e.eval(cmd) {
            Action::Output(entry) => entry.result,
            _ => panic!("expected Action::Output"),
        };
        /// The peer as a wire would present it: its kernel answers on ANOTHER thread, so
        /// its `block_on` never nests inside the engine's (a socket peer is another process).
        struct Peer(Arc<Kernel>);
        impl Resolver for Peer {
            fn issue(
                &self,
                request: Request,
            ) -> Result<(Representation, ikigai_resolve::CacheStatus), ikigai_core::Error>
            {
                let kernel = Arc::clone(&self.0);
                std::thread::spawn(move || kernel.issue(request))
                    .join()
                    .expect("the peer thread")
            }
            fn is_cached(&self, _: &Request, _: &Capability) -> bool {
                false
            }
            fn entries(&self) -> Option<Vec<ikigai_core::SpaceEntry>> {
                let kernel = Arc::clone(&self.0);
                std::thread::spawn(move || Resolver::entries(&*kernel))
                    .join()
                    .expect("the peer thread")
            }
        }
        let local = Engine::new(select_kernel());
        let mounted = Engine::new(Kernel::with_meta_renderer(
            Arc::new(ikigai_resolve::MountedRemote::new(
                Arc::new(Peer(Arc::new(select_kernel()))),
                "urn:gk:",
                "test://peer",
            )),
            Arc::new(JsonRenderer),
        ));
        for (engine, target) in [
            (&local, "urn:test:select"),
            (&mounted, "urn:gk:test:select"),
        ] {
            // The positional form worked before, and is the control.
            assert_eq!(
                run(engine, &format!("source {target} graph=g SELECT 1")).unwrap(),
                "graph=g query=SELECT 1"
            );
            engine.set_piped_input(b"SELECT ?s".to_vec());
            assert_eq!(
                run(engine, &format!("source {target} graph=g")).unwrap(),
                "graph=g query=SELECT ?s",
                "{target}: the piped query fills `query`"
            );
            // One-shot: consumed, so the next batch line goes without `query` as it always
            // did (this test endpoint reports the absence; the real store refuses it).
            assert_eq!(
                run(engine, &format!("source {target} graph=g")).unwrap(),
                "graph=g query=-",
                "{target}: stdin is one-shot"
            );
            // An idle stdin is no value at all: the stage goes without `query`, as before.
            engine.set_piped_input_polled(|| None);
            assert_eq!(
                run(engine, &format!("source {target} graph=g")).unwrap(),
                "graph=g query=-",
                "{target}: an idle stdin fills nothing"
            );
        }
        // A bare `source` whose one argument is required takes stdin too (the contract is
        // fetched because stdin is waiting), and the value flows on through a pipe.
        local.set_piped_input(b"hi".to_vec());
        assert_eq!(
            run(&local, "source urn:test:upper | urn:test:upper").unwrap(),
            "HI"
        );
    }

    /// The other half of ledger #1166: stdin is the hazard ledger #1088 fixed, so it is read
    /// ONLY where the stage could not succeed without it. A leftover OPTIONAL argument, a
    /// positional value, and a stage after the first never touch it.
    #[test]
    fn a_batch_stdin_is_not_read_by_a_source_that_does_not_need_it() {
        let run = |e: &Engine, cmd: &str| match e.eval(cmd) {
            Action::Output(entry) => entry.result.unwrap(),
            _ => panic!("expected Action::Output"),
        };
        let engine = Engine::new(select_kernel());
        let read = std::rc::Rc::new(std::cell::Cell::new(false));
        let flag = std::rc::Rc::clone(&read);
        engine.set_piped_input_with(move || {
            flag.set(true);
            b"stdin".to_vec()
        });
        assert_eq!(run(&engine, "source urn:test:lenient"), "note=none");
        assert_eq!(
            run(&engine, "source urn:test:select graph=g SELECT 1"),
            "graph=g query=SELECT 1"
        );
        assert_eq!(
            run(
                &engine,
                "source urn:test:select graph=g SELECT 1 | urn:test:upper"
            ),
            "GRAPH=G QUERY=SELECT 1"
        );
        assert!(!read.get(), "no stage needed stdin, so nothing read it");
    }

    /// Counts the Meta requests an engine issues through it: its contract fetches. The
    /// kernel answers on another thread, as the #1166 test's peer does, so its `block_on`
    /// never nests inside the engine's.
    struct MetaCounting(Arc<Kernel>, Arc<std::sync::atomic::AtomicUsize>);
    impl MetaCounting {
        fn engine(kernel: Kernel) -> (Engine, Arc<std::sync::atomic::AtomicUsize>) {
            let metas = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            (
                Engine::new(MetaCounting(Arc::new(kernel), Arc::clone(&metas))),
                metas,
            )
        }
    }
    impl Resolver for MetaCounting {
        fn issue(
            &self,
            request: Request,
        ) -> Result<(Representation, ikigai_resolve::CacheStatus), ikigai_core::Error> {
            if request.verb == Verb::Meta {
                self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            let kernel = Arc::clone(&self.0);
            std::thread::spawn(move || kernel.issue(request))
                .join()
                .expect("the kernel thread")
        }
        fn is_cached(&self, _: &Request, _: &Capability) -> bool {
            false
        }
        fn entries(&self) -> Option<Vec<ikigai_core::SpaceEntry>> {
            None
        }
    }

    /// ledger #1305: a batch whose stdin is KNOWN to be empty (`/dev/null`, a closed empty
    /// pipe) fetches no contract for stdin's sake. Before, every bare `source` fetched (and
    /// the kernel cached) its target's Meta in case stdin should fill an argument, so a
    /// scripted `-c` cached rows an interactive session never makes. The probe is asked, the
    /// reader is never run, and a stdin that may still offer bytes is consulted exactly as
    /// before.
    #[test]
    fn a_known_empty_stdin_fetches_no_contract() {
        use std::rc::Rc;
        use std::sync::atomic::Ordering;

        let (engine, metas) = MetaCounting::engine(select_kernel());
        let run = |cmd: &str| match engine.eval(cmd) {
            Action::Output(entry) => entry.result,
            _ => panic!("expected Action::Output"),
        };
        let read = Rc::new(std::cell::Cell::new(false));

        // Known empty: a bare `source` fetches nothing and reads nothing, and the stage that
        // needed a value goes without one, exactly as at an interactive prompt.
        let flag = Rc::clone(&read);
        engine.set_piped_input_probed(
            move || {
                flag.set(true);
                Some(Vec::new())
            },
            || true,
        );
        assert_eq!(run("source urn:test:lenient").unwrap(), "note=none");
        assert_eq!(
            metas.load(Ordering::SeqCst),
            0,
            "no contract for stdin's sake"
        );
        // A required argument with no value is refused, as it is at the prompt. The refusal
        // reads the contract AFTER it failed, for its argument help (ledger #1499) — not for
        // stdin's sake, and the prompt reads it the same way, so a scripted line still makes
        // no row an interactive one would not.
        assert!(run("source urn:test:upper").is_err());
        assert_eq!(
            metas.load(Ordering::SeqCst),
            1,
            "one contract, for the refusal's help"
        );
        metas.store(0, Ordering::SeqCst);
        // A stage with arguments still fetches the contract (it needs it to name them), but
        // an empty stdin fills nothing there either.
        assert_eq!(
            run("source urn:test:select graph=g").unwrap(),
            "graph=g query=-"
        );
        assert_eq!(metas.load(Ordering::SeqCst), 1);
        assert!(!read.get(), "an empty stdin is never read by a source");

        // A stdin that may still offer bytes is consulted as before: the bare `source`
        // fetches its contract and the one required argument takes the value.
        metas.store(0, Ordering::SeqCst);
        engine.set_piped_input_probed(|| Some(b"hi".to_vec()), || false);
        assert_eq!(run("source urn:test:upper").unwrap(), "HI");
        assert_eq!(metas.load(Ordering::SeqCst), 1);

        // A reader with no probe cannot be asked, so it is treated as possibly offering.
        metas.store(0, Ordering::SeqCst);
        engine.set_piped_input_polled(|| None);
        assert_eq!(run("source urn:test:lenient").unwrap(), "note=none");
        assert_eq!(
            metas.load(Ordering::SeqCst),
            1,
            "unprobed: fetched as before"
        );
    }

    /// The delete half of ledger #1305: a bare `delete` on a known-empty stdin fetches no
    /// contract and omits the body; one whose stdin has bytes
    /// still fetches, and takes them.
    #[test]
    fn a_known_empty_stdin_fetches_no_contract_for_a_delete() {
        use std::sync::atomic::Ordering;
        let (engine, metas) = MetaCounting::engine(delete_probe_kernel());
        let run = |cmd: &str| match engine.eval(cmd) {
            Action::Output(entry) => entry.result.unwrap(),
            _ => panic!("expected Action::Output"),
        };
        engine.set_piped_input_probed(|| Some(Vec::new()), || true);
        assert_eq!(run("delete urn:claim"), "no-content");
        assert_eq!(metas.load(Ordering::SeqCst), 0);
        engine.set_piped_input_probed(|| Some(b"note".to_vec()), || false);
        assert_eq!(run("delete urn:claim"), "content:note");
        assert_eq!(metas.load(Ordering::SeqCst), 1);
    }

    /// ledger #2886 (the engine half of #2437): the host's deferred reader is handed the
    /// NAME of the argument stdin will fill, so a host that gives up on an idle stdin can say
    /// which argument to name instead. Before, the reader took no argument and the cli
    /// guessed `content=` for every stage, so `sleep 4 | ikigai -c 'source urn:fn:toUpper'`
    /// told the user to name `content=` and the engine then refused the missing `in`.
    #[test]
    fn a_deferred_reader_is_handed_the_argument_it_fills() {
        use std::cell::RefCell;
        use std::rc::Rc;

        let asked: Rc<RefCell<Vec<String>>> = Rc::default();
        let record = |value: &'static [u8]| {
            let asked = Rc::clone(&asked);
            move |argument: &str| {
                asked.borrow_mut().push(argument.to_string());
                Some(value.to_vec())
            }
        };

        // A source: the one required argument of `urn:test:upper` is `in`.
        let engine = Engine::new(select_kernel());
        let run = |engine: &Engine, cmd: &str| match engine.eval(cmd) {
            Action::Output(entry) => entry.result.unwrap(),
            _ => panic!("expected Action::Output"),
        };
        engine.set_piped_input_probed_for(record(b"hi"), || false);
        assert_eq!(run(&engine, "source urn:test:upper"), "HI");
        assert_eq!(*asked.borrow(), ["in"]);

        // A content-less top-level sink fills `content`.
        asked.borrow_mut().clear();
        let echo = FnEndpoint::new("echo", |inv: &Invocation<'_>| {
            let body = inv.inline_str("content").unwrap_or("");
            Ok(Representation::new(
                ReprType::new("text/plain"),
                format!("stored:{body}").into_bytes(),
            ))
        })
        .with_description(
            Description::new("echo")
                .verb(Verb::Sink)
                .input(ArgSpec::new("content").summary("the body"))
                .output("text/plain"),
        );
        let sinks = Engine::new(Kernel::with_meta_renderer(
            Arc::new(EndpointSpace::new().bind(Exact::new("urn:echo"), echo)),
            Arc::new(JsonRenderer),
        ));
        sinks.set_piped_input_probed_for(record(b"body"), || false);
        assert_eq!(run(&sinks, "sink urn:echo"), "stored:body");
        assert_eq!(*asked.borrow(), ["content"]);

        // A content-less delete whose contract declares `content` (ledger #1230) fills it too.
        asked.borrow_mut().clear();
        let deletes = Engine::new(delete_probe_kernel());
        deletes.set_piped_input_probed_for(record(b"note"), || false);
        assert_eq!(run(&deletes, "delete urn:claim"), "content:note");
        assert_eq!(*asked.borrow(), ["content"]);

        // The old setters still compile and still read, ignoring the name.
        let engine = Engine::new(select_kernel());
        engine.set_piped_input_probed(|| Some(b"hi".to_vec()), || false);
        assert_eq!(run(&engine, "source urn:test:upper"), "HI");
    }

    /// ledger #1272: `printf q | ikigai --mount "urn:gk:=…" -c 'source urn:gk:nl:sparql:check
    /// focus=ledger'` refused "missing required argument content". The contract DID cross the
    /// mount; what the routing rule missed is that `nl:sparql:check` declares its inputs on a
    /// per-verb `ActionSpec`, the multi-verb authoring form, and "is it required?" read only
    /// the FLAT `inputs`. So `content` looked optional, stdin was never taken, and a
    /// positional value was called ambiguous. Local and mounted, the same contract.
    #[test]
    fn a_per_verb_contracts_required_argument_takes_the_batch_stdin() {
        let run = |e: &Engine, cmd: &str| match e.eval(cmd) {
            Action::Output(entry) => entry.result,
            _ => panic!("expected Action::Output"),
        };
        fn check_kernel() -> Kernel {
            let check = FnEndpoint::new("check", |inv: &Invocation<'_>| {
                let content = inv.inline_str("content").unwrap_or("-");
                let focus = inv.inline_str("focus").unwrap_or("-");
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    format!("content={content} focus={focus}").into_bytes(),
                ))
            })
            .with_description(
                Description::new("check").action(
                    ikigai_core::ActionSpec::new(Verb::Source)
                        .input(ArgSpec::new("content").summary("the query"))
                        .input(ArgSpec::new("focus").summary("a focus").optional())
                        .input(ArgSpec::new("preview").summary("rows").optional())
                        .output("text/plain"),
                ),
            );
            Kernel::with_meta_renderer(
                Arc::new(EndpointSpace::new().bind(Exact::new("urn:nl:check"), check)),
                Arc::new(JsonRenderer),
            )
        }
        /// The peer on another thread, as a wire presents it (see the #1166 test).
        struct Peer(Arc<Kernel>);
        impl Resolver for Peer {
            fn issue(
                &self,
                request: Request,
            ) -> Result<(Representation, ikigai_resolve::CacheStatus), ikigai_core::Error>
            {
                let kernel = Arc::clone(&self.0);
                std::thread::spawn(move || kernel.issue(request))
                    .join()
                    .expect("the peer thread")
            }
            fn is_cached(&self, _: &Request, _: &Capability) -> bool {
                false
            }
            fn entries(&self) -> Option<Vec<ikigai_core::SpaceEntry>> {
                let kernel = Arc::clone(&self.0);
                std::thread::spawn(move || Resolver::entries(&*kernel))
                    .join()
                    .expect("the peer thread")
            }
        }
        let local = Engine::new(check_kernel());
        let mounted = Engine::new(Kernel::with_meta_renderer(
            Arc::new(ikigai_resolve::MountedRemote::new(
                Arc::new(Peer(Arc::new(check_kernel()))),
                "urn:gk:",
                "test://peer",
            )),
            Arc::new(JsonRenderer),
        ));
        for (engine, target) in [(&local, "urn:nl:check"), (&mounted, "urn:gk:nl:check")] {
            engine.set_piped_input(b"SELECT ?s".to_vec());
            assert_eq!(
                run(engine, &format!("source {target} focus=ledger")).unwrap(),
                "content=SELECT ?s focus=ledger",
                "{target}: the piped query fills the one REQUIRED argument"
            );
            assert_eq!(
                run(engine, &format!("source {target} focus=ledger SELECT 1")).unwrap(),
                "content=SELECT 1 focus=ledger",
                "{target}: and so does a positional value"
            );
        }
    }

    /// An echo sink that reports whether `content` arrived at all, and what it was.
    fn content_probe_engine() -> Engine {
        let echo = FnEndpoint::new("echo", |inv: &Invocation<'_>| {
            let body = match inv.request.args.get("content") {
                Some(_) => format!("content:{}", inv.inline_str("content").unwrap_or("?")),
                None => "no-content".to_string(),
            };
            Ok(Representation::new(
                ReprType::new("text/plain"),
                body.into_bytes(),
            ))
        })
        .with_description(
            Description::new("echo")
                .verb(Verb::Sink)
                .input(ArgSpec::new("note").summary("a named arg").optional())
                .input(ArgSpec::new("content").summary("the body").optional())
                .output("text/plain"),
        );
        Engine::new(Kernel::with_meta_renderer(
            Arc::new(
                EndpointSpace::new()
                    .bind(Exact::new("urn:echo"), echo)
                    .bind(Exact::new("urn:nothing"), fixed_list("")),
            ),
            Arc::new(JsonRenderer),
        ))
    }

    /// ledger #1088: a reader that finds stdin IDLE answers `None`, and the sink then goes
    /// with NO `content` (not an empty one), so a sink requiring it refuses instead of
    /// writing an empty body. A reader that found bytes, and an empty-but-closed stdin, still
    /// deliver content as before.
    #[test]
    fn an_idle_stdin_sends_the_sink_without_content() {
        let engine = content_probe_engine();
        let run = |e: &Engine, cmd: &str| match e.eval(cmd) {
            Action::Output(entry) => entry.result.unwrap(),
            _ => panic!("expected Action::Output"),
        };
        engine.set_piped_input_polled(|| None);
        assert_eq!(run(&engine, "sink urn:echo note=x"), "no-content");
        engine.set_piped_input_polled(|| Some(b"piped".to_vec()));
        assert_eq!(run(&engine, "sink urn:echo note=x"), "content:piped");
        engine.set_piped_input_polled(|| Some(Vec::new()));
        assert_eq!(run(&engine, "sink urn:echo"), "content:");
        // No piped input at all (a terminal) is unchanged: an empty body.
        assert_eq!(run(&engine, "sink urn:echo"), "content:");
    }

    /// Ledger #3079: `sink X` with nothing after it delivers `content=""`, never no `content`.
    /// Every module's behavior at the REPL depends on this, so each spelling of "nothing" is
    /// pinned: bare, trailing blanks, after a named argument, a quoted empty token, a named
    /// empty `content=`, a sink stage nothing flows into, and an empty upstream.
    #[test]
    fn a_sink_with_nothing_after_its_target_delivers_empty_content() {
        let engine = content_probe_engine();
        for line in [
            "sink urn:echo",
            "sink urn:echo    ",
            "sink urn:echo note=x",
            "sink urn:echo \"\"",
            "sink urn:echo content=",
            "source sink urn:echo",
            "source urn:nothing | sink urn:echo",
        ] {
            let Action::Output(entry) = engine.eval(line) else {
                panic!("expected Action::Output");
            };
            assert_eq!(entry.result.as_deref(), Ok("content:"), "{line}");
        }
    }

    /// Ledger #3079: the one way a `sink` line goes with NO `content` is a batch's idle stdin,
    /// and the stdin is one-shot, so only the first content-less `sink` sees it: the next is
    /// back to an empty body.
    #[test]
    fn only_an_idle_stdin_delivers_no_content_and_only_once() {
        let engine = content_probe_engine();
        let run = |line: &str| match engine.eval(line) {
            Action::Output(entry) => entry.result.unwrap(),
            _ => panic!("expected Action::Output"),
        };
        engine.set_piped_input_polled(|| None);
        assert_eq!(run("sink urn:echo"), "no-content");
        assert_eq!(run("sink urn:echo"), "content:");
        // A stdin at its end having offered nothing (`< /dev/null`) is an empty body, not idle.
        engine.set_piped_input_probed(|| Some(Vec::new()), || true);
        assert_eq!(run("sink urn:echo"), "content:");
    }

    /// Ledger #3079, the trap the documentation warns of: a request made directly with no
    /// `content` reaches the endpoint with none and the same `sink` typed at the REPL reaches
    /// it with an empty one, so an endpoint that refuses only a MISSING `content` answers the
    /// two differently. One that treats blank as missing refuses both.
    #[test]
    fn a_bare_sink_differs_from_a_direct_call_unless_the_endpoint_treats_blank_as_missing() {
        // Refuses a missing `content`, as `inline_str` does, and takes any value it is given.
        let unchecked = FnEndpoint::new("unchecked", |inv: &Invocation<'_>| {
            let body = inv.inline_str("content")?;
            Ok(Representation::new(
                ReprType::new("text/plain"),
                format!("took:{body}").into_bytes(),
            ))
        })
        .with_description(
            Description::new("unchecked")
                .verb(Verb::Sink)
                .verb(Verb::Meta)
                .input(ArgSpec::new("content").summary("the body")),
        );
        let kernel = Arc::new(Kernel::with_meta_renderer(
            Arc::new(
                EndpointSpace::new()
                    .bind(Exact::new("urn:test:unchecked"), unchecked)
                    .bind(Exact::new("urn:test:store"), store_endpoint()),
            ),
            Arc::new(JsonRenderer),
        ));
        let direct = |target: &str| {
            let request = Request::new(Verb::Sink, Iri::parse(target).unwrap());
            kernel.issue(request).map(|(answer, _)| answer)
        };
        let engine = Engine::new(Arc::clone(&kernel));
        let at_the_repl = |target: &str| match engine.eval(&format!("sink {target}")) {
            Action::Output(entry) => entry.result,
            _ => panic!("expected Action::Output"),
        };

        // Called directly, the argument is absent, and that is refused...
        assert!(matches!(
            direct("urn:test:unchecked"),
            Err(ikigai_core::Error::MissingArgument(_))
        ));
        // ...and at the REPL it is present and empty, so the endpoint runs on it.
        assert_eq!(at_the_repl("urn:test:unchecked").as_deref(), Ok("took:"));

        // An endpoint that treats blank as missing answers the same both ways.
        assert!(matches!(
            direct("urn:test:store"),
            Err(ikigai_core::Error::MissingArgument(_))
        ));
        assert!(at_the_repl("urn:test:store")
            .unwrap_err()
            .starts_with("missing required argument `content`"));
    }

    /// Two DELETE endpoints: `urn:claim` declares `content` on its per-verb Delete (a release
    /// note, as the ledger's claim does), `urn:plain` declares no body at all. Each answers
    /// what `content` it received.
    fn delete_probe_engine() -> Engine {
        Engine::new(delete_probe_kernel())
    }

    /// The kernel behind [`delete_probe_engine`].
    fn delete_probe_kernel() -> Kernel {
        Kernel::with_meta_renderer(Arc::new(delete_probe_space()), Arc::new(JsonRenderer))
    }

    fn delete_probe_space() -> EndpointSpace {
        use ikigai_core::ActionSpec;
        let probe = |id: &'static str| {
            FnEndpoint::new(id, |inv: &Invocation<'_>| {
                let body = match inv.request.args.get("content") {
                    Some(_) => format!("content:{}", inv.inline_str("content").unwrap_or("?")),
                    None => "no-content".to_string(),
                };
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    body.into_bytes(),
                ))
            })
        };
        let claim = probe("claim").with_description(
            Description::new("claim").action(
                ActionSpec::new(Verb::Delete)
                    .input(ArgSpec::new("item").summary("the item"))
                    .input(ArgSpec::new("content").summary("a release note").optional()),
            ),
        );
        let plain = probe("plain").with_description(
            Description::new("plain")
                .verb(Verb::Delete)
                .input(ArgSpec::new("item").summary("the item")),
        );
        EndpointSpace::new()
            .bind(Exact::new("urn:claim"), claim)
            .bind(Exact::new("urn:plain"), plain)
    }

    #[test]
    fn bare_delete_without_meta_omits_content_even_with_stdin() {
        let engine = Engine::new(Kernel::new(Arc::new(delete_probe_space())));
        let delete = || output(engine.eval("delete urn:claim")).unwrap();
        assert_eq!(delete(), "no-content");
        engine.set_piped_input(b"note".to_vec());
        assert_eq!(delete(), "no-content");
        assert_eq!(
            output(engine.eval("sink urn:plain")).unwrap(),
            "content:note"
        );
    }

    #[test]
    fn delete_preserves_explicit_empty_content() {
        let engine = delete_probe_engine();
        assert_eq!(
            output(engine.eval(r#"delete urn:claim content="""#)).unwrap(),
            "content:"
        );
    }

    #[test]
    fn delete_missing_required_content_names_the_argument_and_how_to_supply_it() {
        let endpoint = FnEndpoint::new("unlink", |inv: &Invocation<'_>| {
            inv.inline_str("content")?;
            Ok(Representation::new(ReprType::new("text/plain"), Vec::new()))
        })
        .with_description(
            Description::new("unlink")
                .verb(Verb::Delete)
                .input(ArgSpec::new("content").summary("the object item")),
        );
        let space = EndpointSpace::new().bind(Exact::new("urn:unlink"), endpoint);
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ));
        let err = output(engine.eval("delete urn:unlink")).unwrap_err();
        assert_eq!(
            err,
            "missing required argument `content`\n       \
             `content`: the object item\n       \
             pipe a value in or pass content=…"
        );
    }

    #[test]
    fn bare_delete_omits_content() {
        let engine = delete_probe_engine();
        let run = |line| output(engine.eval(line)).unwrap();
        assert_eq!(run("delete urn:plain"), "no-content");
        assert_eq!(run("delete urn:claim"), "no-content");
        assert_eq!(run("delete urn:claim item=7"), "no-content");
        assert_eq!(run("sink urn:plain"), "content:");
    }

    /// ledger #1230: `printf note | ikigai -c "delete urn:iki:ledger:claim item=N"` sent the
    /// delete with NO note, because a batch's stdin reached only a content-less `sink`. A
    /// content-less `delete` whose contract declares `content` takes it now; one that declares
    /// no body never reads stdin (so an inherited idle pipe costs it nothing); an idle stdin
    /// sends no body; and a named or trailing body wins.
    #[test]
    fn a_batch_stdin_reaches_a_delete_that_declares_content() {
        let engine = delete_probe_engine();
        let run = |cmd: &str| match engine.eval(cmd) {
            Action::Output(entry) => entry.result.unwrap(),
            _ => panic!("expected Action::Output"),
        };
        engine.set_piped_input_polled(|| Some(Vec::new()));
        assert_eq!(run("delete urn:claim item=7"), "no-content", "empty stdin");

        engine.set_piped_input(b"released: done".to_vec());
        assert_eq!(run("delete urn:claim item=7"), "content:released: done");
        assert_eq!(
            run("delete urn:claim item=7"),
            "no-content",
            "stdin is one-shot"
        );

        let read = std::rc::Rc::new(std::cell::Cell::new(false));
        let seen = std::rc::Rc::clone(&read);
        engine.set_piped_input_polled(move || {
            seen.set(true);
            Some(b"stdin".to_vec())
        });
        assert_eq!(run("delete urn:plain item=7"), "no-content");
        assert!(!read.get(), "a delete with no `content` never reads stdin");
        // ...and the payload is still there for the delete that does take it.
        assert_eq!(run("delete urn:claim item=7"), "content:stdin");

        engine.set_piped_input_polled(|| None);
        assert_eq!(
            run("delete urn:claim item=7"),
            "no-content",
            "idle stdin sends no body"
        );

        engine.set_piped_input(b"piped".to_vec());
        assert_eq!(
            run("delete urn:claim item=7 content=named"),
            "content:named",
            "a named body wins"
        );
        assert_eq!(
            run("delete urn:claim item=7 trailing words"),
            "content:trailing words",
            "and so does a trailing one"
        );
        assert_eq!(
            run("delete urn:claim item=7"),
            "content:piped",
            "neither consumed the stdin"
        );
    }

    /// ledger #1069, Brian's NARROW rule, pinned both ways: a sink remainder that is ONE
    /// quoted token is unquoted with `content="…"`'s escapes; everything else is verbatim.
    #[test]
    fn a_sink_remainder_that_is_one_quoted_token_is_unquoted_and_nothing_else_is() {
        let engine = content_probe_engine();
        let run = |cmd: &str| match engine.eval(cmd) {
            Action::Output(entry) => entry.result.unwrap(),
            _ => panic!("expected Action::Output"),
        };
        // Unquoted: one quoted token, with the same escapes `content="…"` reads.
        assert_eq!(run(r#"sink urn:echo "a note""#), "content:a note");
        assert_eq!(run(r#"sink urn:echo "say \"hi\"""#), r#"content:say "hi""#);
        assert_eq!(run(r#"sink urn:echo """#), "content:");
        assert_eq!(run(r#"sink urn:echo note=x "a note""#), "content:a note");
        assert_eq!(
            run(r#"sink urn:echo "a note""#),
            run(r#"sink urn:echo content="a note""#),
            "the remainder and content= read one quoting rule"
        );
        // The way to store the quote marks themselves.
        assert_eq!(run(r#"sink urn:echo "\"a note\"""#), r#"content:"a note""#);
        // Verbatim: everything that is not exactly one quoted token.
        for verbatim in [
            r#""a" "b""#,
            r#"{"k": "v"}"#,
            r#""a note" trailing"#,
            r#"leading "a note""#,
            r#""unterminated"#,
            r#""ends in an escape\"#,
            r#"<urn:s> <urn:p> "o" ."#,
            "remember   the milk",
        ] {
            assert_eq!(
                run(&format!("sink urn:echo {verbatim}")),
                format!("content:{verbatim}"),
                "{verbatim} must stay verbatim"
            );
        }
    }

    /// ledger #1069: `exists` issues the EXISTS verb (not a Source) and shows the answer;
    /// arguments route by the declared contract as `source`'s do; a pipeline is refused.
    #[test]
    fn exists_issues_the_exists_verb() {
        let probe = FnEndpoint::new("probe", |inv: &Invocation<'_>| {
            let answer = match inv.request.verb {
                Verb::Exists => format!("exists:{}", inv.inline_str("name").unwrap_or("-")),
                other => format!("wrong verb {other:?}"),
            };
            Ok(Representation::new(
                ReprType::new("text/plain"),
                answer.into_bytes(),
            ))
        })
        .with_description(
            Description::new("probe")
                .verb(Verb::Source)
                .verb(Verb::Exists)
                .input(ArgSpec::new("name").summary("what to look for"))
                .output("text/plain"),
        );
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(EndpointSpace::new().bind(Exact::new("urn:probe"), probe)),
            Arc::new(JsonRenderer),
        ));
        let result = |cmd: &str| match engine.eval(cmd) {
            Action::Output(entry) => entry.result,
            _ => panic!("expected Action::Output"),
        };
        assert_eq!(result("exists urn:probe name=a").unwrap(), "exists:a");
        assert_eq!(result("exists urn:probe b").unwrap(), "exists:b");
        let usage = result("exists").unwrap_err();
        assert!(usage.contains("exists <iri>"), "{usage}");
        let piped = result("exists urn:probe a | urn:probe").unwrap_err();
        assert!(piped.contains("single resource"), "{piped}");
    }

    #[test]
    fn cache_reports_computed_then_cached() {
        let engine = builtin_engine();
        let first = entry(engine.eval("source urn:test:upper hi"));
        assert_eq!(first.cache.label().as_deref(), Some("computed"));
        // Same request again: served from the cache without recomputing.
        let second = entry(engine.eval("source urn:test:upper hi"));
        assert_eq!(second.cache.label().as_deref(), Some("cached"));
        // A different input is a fresh computation.
        let other = entry(engine.eval("source urn:test:upper bye"));
        assert_eq!(other.cache.label().as_deref(), Some("computed"));
    }

    #[test]
    fn sink_then_source_round_trips_a_file_gated_by_capability() {
        let root = std::env::temp_dir().join(format!("ikigai-engine-fs-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(ikigai_fs::space(&root)),
            Arc::new(JsonRenderer),
        ));

        // Owner (root capability): write a file, then read it back.
        assert!(output(engine.eval("sink urn:file:notes.txt remember the milk")).is_ok());
        assert_eq!(
            output(engine.eval("source urn:file:notes.txt")).unwrap(),
            "remember the milk"
        );

        engine.set_piped_input(b"x".to_vec());
        let err = output(engine.eval("sink urn:file:notes.txt bogus=1")).unwrap_err();
        assert!(err.contains("content=\"bogus=1\""), "{err}");
        assert_eq!(
            output(engine.eval("source urn:file:notes.txt")).unwrap(),
            "remember the milk"
        );
        // Narrow the session to read-only on the root: reads still work, but the
        // capability-gated endpoint refuses the write — exactly like a read it
        // doesn't authorise.
        let read_only = format!("cap urn:cap:fs:read:{}", root.display());
        assert!(output(engine.eval(&read_only)).is_ok());
        assert_eq!(
            output(engine.eval("source urn:file:notes.txt")).unwrap(),
            "remember the milk"
        );
        assert!(output(engine.eval("sink urn:file:notes.txt nope")).is_err());
        // The refused write left the file untouched.
        assert_eq!(
            output(engine.eval("source urn:file:notes.txt")).unwrap(),
            "remember the milk"
        );

        std::fs::remove_dir_all(&root).ok();
    }

    fn sink_without_description(stored: &Arc<Mutex<String>>) -> FnEndpoint {
        let stored = Arc::clone(stored);
        FnEndpoint::new("store", move |inv: &Invocation<'_>| {
            *stored.lock().unwrap() = inv.inline_str("content")?.to_owned();
            Ok(Representation::new(
                ReprType::new("text/plain"),
                b"stored".to_vec(),
            ))
        })
    }

    #[test]
    fn sink_leaves_stdin_for_the_next_target() {
        let a = Arc::default();
        let b = Arc::default();
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:test:a"), sink_without_description(&a))
            .bind(Exact::new("urn:test:b"), sink_without_description(&b));
        let engine = Engine::new(Kernel::new(Arc::new(space)));
        engine.set_piped_input(b"x".to_vec());
        output(engine.eval("sink urn:test:a text")).unwrap();
        output(engine.eval("sink urn:test:b")).unwrap();
        assert_eq!(*a.lock().unwrap(), "text");
        assert_eq!(*b.lock().unwrap(), "x");
    }

    #[test]
    fn sink_advice_works_without_declared_content() {
        let stored = Arc::default();
        let space =
            EndpointSpace::new().bind(Exact::new("urn:test:x"), sink_without_description(&stored));
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ));
        let err = output(engine.eval("sink urn:test:x a=b")).unwrap_err();
        assert!(err.contains("declares no argument `a`"), "{err}");
        assert!(err.ends_with(r#"content="a=b""#), "{err}");
        assert!(stored.lock().unwrap().is_empty());
        output(engine.eval(r#"sink urn:test:x content="a=b""#)).unwrap();
        assert_eq!(*stored.lock().unwrap(), "a=b");
    }

    #[test]
    fn sink_refuses_undeclared_named_word() {
        let engine = write_engine();
        engine.set_piped_input(b"x".to_vec());
        let err = output(engine.eval("sink urn:test:write bogus=1")).unwrap_err();
        assert!(err.contains("declares no argument `bogus`"), "{err}");
        assert!(err.ends_with("content=\"bogus=1\""), "{err}");
        let err =
            output(engine.eval(r#"sink urn:test:write url=x bogus="two words""#)).unwrap_err();
        assert!(err.ends_with(r#"content="bogus=\"two words\"""#), "{err}");
    }

    #[test]
    fn sink_preserves_text_and_open_or_unreadable_contracts() {
        let engine = write_engine();
        for (input, expected) in [
            ("https://example.org/?a=b", "https://example.org/?a=b"),
            ("urn:x:a=b", "urn:x:a=b"),
            ("2+2=4", "2+2=4"),
            ("hello a=b", "hello a=b"),
            ("content=\"a=b\"", "a=b"),
        ] {
            assert_eq!(
                output(engine.eval(&format!("sink urn:test:write {input}"))).unwrap(),
                format!("Sink url= content={expected}")
            );
        }
        let endpoint = FnEndpoint::new("echo", |inv: &Invocation<'_>| {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                format!(
                    "{}:{}",
                    inv.inline_str("bogus").unwrap_or("-"),
                    inv.inline_str("content").unwrap_or("-")
                )
                .into_bytes(),
            ))
        });
        let engine = Engine::new(Kernel::new(Arc::new(
            EndpointSpace::new().bind(Exact::new("urn:test:echo"), endpoint),
        )));
        assert_eq!(
            output(engine.eval("sink urn:test:echo bogus=1")).unwrap(),
            "-:bogus=1"
        );
        let endpoint = FnEndpoint::new("open", |inv: &Invocation<'_>| {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                inv.inline_str("bogus").unwrap_or("-").as_bytes().to_vec(),
            ))
        })
        .with_description(
            Description::new("open")
                .verb(Verb::Sink)
                .input(ArgSpec::new("content").optional())
                .open_arguments("extra names"),
        );
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(EndpointSpace::new().bind(Exact::new("urn:test:open"), endpoint)),
            Arc::new(JsonRenderer),
        ));
        assert_eq!(
            output(engine.eval("sink urn:test:open bogus=1")).unwrap(),
            "1"
        );
    }

    #[test]
    fn sink_routes_leading_named_args_then_verbatim_content() {
        let engine = write_engine();
        // `url=` is a declared arg → named; the rest is the body, byte-exact.
        assert_eq!(
            output(engine.eval("sink urn:test:write url=https://h/p the  body  text")).unwrap(),
            "Sink url=https://h/p content=the  body  text"
        );
    }

    #[test]
    fn sink_with_no_named_args_is_all_content() {
        let engine = write_engine();
        // No leading `key=value` word, so the whole remainder is content.
        assert_eq!(
            output(engine.eval("sink urn:test:write just content here")).unwrap(),
            "Sink url= content=just content here"
        );
    }

    #[test]
    fn delete_command_issues_the_delete_verb_with_named_args() {
        let engine = write_engine();
        assert_eq!(
            output(engine.eval("delete urn:test:write url=https://h/p")).unwrap(),
            "Delete url=https://h/p content="
        );
        assert_eq!(
            output(engine.eval("delete urn:test:write nope=1")).unwrap(),
            "Delete url= content=nope=1"
        );
    }

    #[test]
    fn sink_honours_a_named_content_argument() {
        // The regression: `content` is a declared argument, so `content=` was consumed as
        // a named arg — and then overwritten by the unconditional remainder fallback,
        // because `with_arg` is last-wins. The body arrived EMPTY, which most sinks accept
        // (an empty SPARQL update is a legal no-op), so the write read as a success while
        // storing nothing.
        let engine = write_engine();
        assert_eq!(
            output(
                engine.eval(r#"sink urn:test:write content="INSERT DATA { <urn:a> <urn:b> 42 }""#)
            )
            .unwrap(),
            "Sink url= content=INSERT DATA { <urn:a> <urn:b> 42 }"
        );
        // …and it composes with the other named arguments, in either order.
        assert_eq!(
            output(engine.eval(r#"sink urn:test:write url=https://h/p content="body""#)).unwrap(),
            "Sink url=https://h/p content=body"
        );
        assert_eq!(
            output(engine.eval(r#"sink urn:test:write content="body" url=https://h/p"#)).unwrap(),
            "Sink url=https://h/p content=body"
        );
    }

    #[test]
    fn delete_honours_a_named_content_argument() {
        // `delete` shares `write_request`, so it had the same defect — and the same fix.
        let engine = write_engine();
        assert_eq!(
            output(engine.eval(r#"delete urn:test:write content="a body""#)).unwrap(),
            "Delete url= content=a body"
        );
    }

    #[test]
    fn sink_refuses_a_body_given_both_ways() {
        // Two bodies with no rule for choosing between them: refuse rather than pick one
        // and drop the other, which is the failure mode this whole fix is about.
        let engine = write_engine();
        let err =
            output(engine.eval(r#"sink urn:test:write content="a" and also this"#)).unwrap_err();
        assert!(err.contains("content twice"), "{err}");
        assert!(err.contains("and also this"), "{err}");
    }

    #[test]
    fn a_named_content_is_not_the_whole_remainder() {
        // Only the *named* value is the body — a following word that happens to look like
        // an undeclared `key=value` is still a remainder, so this stays an error rather
        // than quietly appending to the named body.
        let engine = write_engine();
        assert!(output(engine.eval(r#"sink urn:test:write content="a" nope=1"#)).is_err());
    }

    #[test]
    fn a_pipeline_sink_stage_honours_named_content_when_nothing_is_piped() {
        // A `sink` stage with no upstream (here: the only stage of a spec) has no pipe to
        // take its body from, so `content=` is the body — the `unwrap_or(&[])` fallback
        // used to overwrite it with the empty slice.
        let engine = pipe_sink_engine();
        assert_eq!(
            output(engine.eval(r#"source sink urn:test:write content="stored""#)).unwrap(),
            "Sink url= content=stored"
        );
    }

    #[test]
    fn a_piped_sink_stage_refuses_a_named_content() {
        // The pipe IS the body of a piped sink stage, so naming one too is two bodies —
        // the same ambiguity a stray positional word already refuses.
        let engine = pipe_sink_engine();
        let err = output(
            engine.eval(r#"source urn:test:upper hi | sink urn:test:write content="other""#),
        )
        .unwrap_err();
        assert!(err.contains("content twice"), "{err}");
    }

    /// An engine with both a `toUpper` source and the `urn:test:write` sink, so a
    /// pipeline can *produce* a value and then *store* it into a sink terminal.
    /// An engine for `key=<iri>` (ledger #2508): `urn:test:probe` declares inputs that read
    /// their own bodies, so the kernel hands them the argument as given, and answers which
    /// kind each one was; `urn:test:note` is a referent; `urn:test:upper` takes `in` by value.
    fn reference_engine() -> Engine {
        fn seen(inv: &Invocation<'_>) -> String {
            let mut args: Vec<String> = inv
                .request
                .args
                .iter()
                .map(|(name, arg)| match arg {
                    ArgRef::Reference(iri) => format!("{name}=ref {}", iri.as_str()),
                    ArgRef::Inline(bytes) => {
                        format!("{name}=inline {}", String::from_utf8_lossy(bytes))
                    }
                    ArgRef::Content(_) => format!("{name}=content"),
                })
                .collect();
            args.sort();
            args.join(" ")
        }
        let probe = FnEndpoint::new("probe", |inv: &Invocation<'_>| {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                seen(inv).into_bytes(),
            ))
        })
        .with_description(
            Description::new("probe")
                .verb(Verb::Source)
                .verb(Verb::Sink)
                .input(ArgSpec::new("in").reads_body())
                .input(ArgSpec::new("meta").optional().reads_body())
                .input(ArgSpec::new("content").optional().reads_body()),
        );
        let note = FnEndpoint::new("note", |_: &Invocation<'_>| {
            Ok(Representation::new(ReprType::new("text/plain"), b"world".to_vec()).cacheable())
        });
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:test:probe"), probe)
            .bind(Exact::new("urn:test:note"), note)
            .bind(Exact::new("urn:test:upper"), builtins::to_upper());
        Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ))
    }

    /// ledger #2508: an unquoted `key=<iri>` sends a reference, and the target's contract
    /// settles it — a body-reading input gets the reference, a by-value one the referent.
    #[test]
    fn an_unquoted_angle_bracketed_value_is_a_reference() {
        let engine = reference_engine();
        assert_eq!(
            output(engine.eval("source urn:test:probe in=<urn:test:note>")).unwrap(),
            "in=ref urn:test:note"
        );
        assert_eq!(
            output(engine.eval("source urn:test:upper in=<urn:test:note>")).unwrap(),
            "WORLD"
        );
        // A reference is named, so a positional value still routes to what is left.
        assert_eq!(
            output(engine.eval("source urn:test:probe meta=<urn:test:note> hi")).unwrap(),
            "in=inline hi meta=ref urn:test:note"
        );
        // A piped stage, and a pipeline `sink` stage.
        assert_eq!(
            output(engine.eval("source urn:test:upper hi | urn:test:probe meta=<urn:test:note>"))
                .unwrap(),
            "in=inline HI meta=ref urn:test:note"
        );
        assert_eq!(
            output(
                engine.eval("source urn:test:upper hi | sink urn:test:probe meta=<urn:test:note>")
            )
            .unwrap(),
            "content=inline HI meta=ref urn:test:note"
        );
    }

    /// ledger #2508: a quoted value is literal text, however it looks.
    #[test]
    fn a_quoted_angle_bracketed_value_stays_literal() {
        let engine = reference_engine();
        for line in [
            "source urn:test:probe in=\"<urn:test:note>\"",
            "source urn:test:probe \"in=<urn:test:note>\"",
        ] {
            assert_eq!(
                output(engine.eval(line)).unwrap(),
                "in=inline <urn:test:note>",
                "{line}"
            );
        }
        assert_eq!(
            output(
                engine.eval(
                    "source urn:test:upper hi | sink urn:test:probe meta=\"<urn:test:note>\""
                )
            )
            .unwrap(),
            "content=inline HI meta=inline <urn:test:note>"
        );
        // Only a whole `<…>` value is a reference.
        assert_eq!(
            output(engine.eval("source urn:test:probe in=a<urn:test:note>")).unwrap(),
            "in=inline a<urn:test:note>"
        );
    }

    /// ledger #2508: an unquoted `<…>` that is not an IRI is refused, saying how to send it
    /// as text, rather than sent as text that looked like a reference.
    #[test]
    fn an_unquoted_angle_bracketed_non_iri_is_refused() {
        let engine = reference_engine();
        let error = output(engine.eval("source urn:test:upper in=<b>")).unwrap_err();
        assert!(error.contains("`in=<b>`"), "{error}");
        assert!(error.contains("in=\"<b>\""), "{error}");
        assert_eq!(
            output(engine.eval("source urn:test:upper in=\"<b>\"")).unwrap(),
            "<B>"
        );
    }

    /// ledger #2508: an argument is given once, one way — a reference and a value for the
    /// same name, or two references, are refused as a repeat.
    #[test]
    fn a_reference_given_twice_is_refused() {
        let engine = reference_engine();
        let refusal = format!("invalid argument `meta`: {GIVEN_TWICE}");
        for line in [
            "source urn:test:probe meta=<urn:test:note> meta=<urn:test:note> hi",
            "source urn:test:probe meta=<urn:test:note> meta=x hi",
            "source urn:test:upper hi | sink urn:test:probe meta=x meta=<urn:test:note>",
            "plan urn:test:probe meta=<urn:test:note> meta=x hi",
        ] {
            assert_eq!(output(engine.eval(line)).unwrap_err(), refusal, "{line}");
        }
    }

    /// ledger #2508: `plan` renders a reference as `ik:ref`, and a quoted one as a value.
    #[test]
    fn plan_renders_a_reference_as_ik_ref() {
        let engine = reference_engine();
        let plan = output(engine.eval("plan urn:test:probe in=<urn:test:note>")).unwrap();
        assert!(plan.contains("ik:ref <urn:test:note>"), "{plan}");
        let plan = output(
            engine.eval("plan urn:test:upper hi | sink urn:test:probe meta=<urn:test:note>"),
        )
        .unwrap();
        assert!(plan.contains("ik:ref <urn:test:note>"), "{plan}");
        let plan = output(engine.eval("plan urn:test:probe in=\"<urn:test:note>\"")).unwrap();
        assert!(!plan.contains("ik:ref"), "{plan}");
        assert!(plan.contains("ik:value \"<urn:test:note>\""), "{plan}");
    }

    fn pipe_sink_engine() -> Engine {
        let endpoint = FnEndpoint::new("write", |inv: &Invocation<'_>| {
            let url = inv.inline_str("url").unwrap_or("");
            let content = inv.inline_str("content").unwrap_or("");
            Ok(Representation::new(
                ReprType::new("text/plain"),
                format!("{:?} url={url} content={content}", inv.request.verb).into_bytes(),
            ))
        })
        .with_description(
            Description::new("write")
                .verb(Verb::Sink)
                .input(ArgSpec::new("url").summary("the target URL"))
                .input(ArgSpec::new("content").summary("the body")),
        );
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:test:upper"), builtins::to_upper())
            .bind(Exact::new("urn:test:write"), endpoint);
        Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ))
    }

    #[test]
    fn pipeline_sink_terminal_stores_the_piped_value() {
        // `A | sink <iri>` routes the upstream stage's output into the sink's
        // `content` (the regression: `sink` as a non-first stage used to be read as
        // a `source` of the bare IRI `sink` → "No scheme found").
        let engine = pipe_sink_engine();
        assert_eq!(
            output(engine.eval("source urn:test:upper hello | sink urn:test:write")).unwrap(),
            "Sink url= content=HELLO"
        );
    }

    #[test]
    fn pipeline_sink_terminal_takes_leading_named_args_then_the_pipe() {
        // Leading `key=value` for a declared arg is named; the pipe still fills content.
        let engine = pipe_sink_engine();
        assert_eq!(
            output(engine.eval("source urn:test:upper hi | sink urn:test:write url=https://h/p"))
                .unwrap(),
            "Sink url=https://h/p content=HI"
        );
    }

    #[test]
    fn pipeline_sink_terminal_rejects_a_stray_positional_word() {
        // A piped sink's content is the pipe, so a bare (non-`key=value`) word has
        // nowhere to go — that's a usage error, not silent content.
        let engine = pipe_sink_engine();
        let err =
            output(engine.eval("source urn:test:upper hi | sink urn:test:write junk")).unwrap_err();
        assert!(err.contains("takes its content from the pipe"), "{err}");
    }

    /// A representation that is not valid UTF-8 (a PDF-ish header with raw bytes).
    const BINARY: &[u8] = b"%PDF-1.4\n\xff\xd8\x00\xfe binary body";

    /// An engine for the binary-pipe regression: `urn:test:pdf` emits [`BINARY`],
    /// `urn:test:digest` (source) and `urn:test:store` (sink) read their `content`
    /// argument raw and report its length and whether it round-tripped byte-exact.
    /// The regression: the engine decoded every stage's output as UTF-8, so piping
    /// any binary representation died with "invalid utf-8 sequence". The spawner
    /// routes single-source forks through the parallel path, covering it too.
    fn binary_engine() -> Engine {
        let pdf = FnEndpoint::new("pdf", |_: &Invocation<'_>| {
            Ok(Representation::new(
                ReprType::new("application/pdf"),
                BINARY.to_vec(),
            ))
        });
        let report = |bytes: &[u8]| format!("{} bytes, intact={}", bytes.len(), bytes == BINARY);
        let digest = FnEndpoint::new("digest", move |inv: &Invocation<'_>| {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                report(inv.inline_arg("content")?).into_bytes(),
            ))
        })
        .with_description(
            Description::new("digest").input(ArgSpec::new("content").summary("raw bytes")),
        );
        let store = FnEndpoint::new("store", move |inv: &Invocation<'_>| {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                format!("stored {}", report(inv.inline_arg("content")?)).into_bytes(),
            ))
        })
        .with_description(
            Description::new("store")
                .verb(Verb::Sink)
                .input(ArgSpec::new("content").summary("raw bytes")),
        );
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:test:pdf"), pdf)
            .bind(Exact::new("urn:test:digest"), digest)
            .bind(Exact::new("urn:test:store"), store)
            .bind(Exact::new("urn:test:upper"), builtins::to_upper());
        Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ))
        .with_spawner(Arc::new(InlineSpawner))
    }

    #[test]
    fn pipe_passes_binary_bytes_through_untouched() {
        // The regression: `source <binary> | <stage>` — the piped representation
        // must reach the next stage's `content` byte-for-byte, not via a UTF-8
        // String.
        let out = output(binary_engine().eval("source urn:test:pdf | urn:test:digest")).unwrap();
        assert_eq!(out, format!("{} bytes, intact=true", BINARY.len()));
    }

    #[test]
    fn pipeline_sink_terminal_passes_binary_content() {
        // The write dual: a sink terminal stores the piped bytes exactly.
        let out =
            output(binary_engine().eval("source urn:test:pdf | sink urn:test:store")).unwrap();
        assert_eq!(out, format!("stored {} bytes, intact=true", BINARY.len()));
    }

    #[test]
    fn fork_fans_binary_input_to_each_branch() {
        // Single-source branches under a spawner take the parallel path — the
        // binary input must survive the fan-out to every branch.
        let out = output(
            binary_engine().eval("source urn:test:pdf | ( urn:test:digest ; urn:test:digest )"),
        )
        .unwrap();
        let each = format!("{} bytes, intact=true", BINARY.len());
        assert_eq!(out, format!("{each}\n{each}"));
    }

    #[test]
    fn fork_branches_may_emit_binary_that_pipes_onward() {
        // Branch *outputs* are binary here: the parallel join must carry bytes too
        // (it used to decode each branch), newline-joining them for the next stage.
        let out =
            output(binary_engine().eval(
                "source urn:test:upper hi | ( urn:test:pdf ; urn:test:pdf ) | urn:test:digest",
            ))
            .unwrap();
        assert_eq!(out, format!("{} bytes, intact=false", BINARY.len() * 2 + 1));
    }

    #[test]
    fn map_rejects_a_binary_upstream_naming_the_operator() {
        // `..` splits on newlines — inherently textual — so a binary upstream is a
        // clear error naming the operator, not a bare utf-8 decode failure.
        let err =
            output(binary_engine().eval("source urn:test:pdf .. urn:test:upper")).unwrap_err();
        assert!(err.contains("`..`"), "{err}");
        assert!(err.contains("not UTF-8"), "{err}");
    }

    #[test]
    fn displaying_binary_output_points_at_a_sink_terminal() {
        // A binary value can flow through a pipe but not onto the screen: the
        // terminal render says so and points at `sink` as the way to keep bytes.
        let err = output(binary_engine().eval("source urn:test:pdf")).unwrap_err();
        assert!(err.contains("not UTF-8 text"), "{err}");
        assert!(err.contains("sink"), "{err}");
    }

    #[test]
    fn cap_combines_registered_profiles() {
        let engine = builtin_engine();
        engine.define_cap_profile("read-only", ["urn:cap:fs:read:/ws"]);
        engine.define_cap_profile("lisp", ["urn:cap:lisp"]);

        output(engine.eval("cap read-only lisp")).unwrap();
        assert!(engine.capability().allows("urn:cap:fs:read:/ws"));
        assert!(engine.capability().allows("urn:cap:lisp"));
        assert!(!engine.capability().allows("urn:cap:fs:write:/ws"));
    }

    #[test]
    fn cap_and_seal_accept_profiles_scopes_and_shorthand_together() {
        let read = "urn:cap:fs:read:/ws";
        let lisp = "urn:cap:lisp";
        let net = "urn:cap:net:example.com";
        for prefix in ["cap", "cap seal"] {
            for (words, expected) in [
                ("read-only", vec![read]),
                ("urn:cap:lisp", vec![lisp]),
                ("read-only urn:cap:lisp", vec![read, lisp]),
                ("net-example.com", vec![net]),
                ("lisp read-only net-example.com", vec![read, lisp, net]),
                ("read-only lisp read-only urn:cap:lisp", vec![read, lisp]),
            ] {
                let engine = builtin_engine();
                engine.define_cap_profile("read-only", [read]);
                engine.define_cap_profile("lisp", [lisp]);
                let command = format!("{prefix} {words}");
                output(engine.eval(&command)).unwrap_or_else(|e| panic!("{command}: {e}"));
                assert_eq!(
                    engine.capability(),
                    Capability::scoped(expected),
                    "{command}"
                );
                if prefix == "cap seal" {
                    assert!(engine.is_sealed());
                    assert_eq!(engine.floor(), engine.capability());
                    output(engine.eval("cap reset")).unwrap();
                    assert_eq!(engine.capability(), engine.floor());
                }
            }

            let engine = builtin_engine();
            engine.define_cap_profile("read-only", [read]);
            engine.define_cap_profile("lisp", [lisp]);
            output(engine.eval("cap read-only")).unwrap();
            let held = engine.capability();
            let floor = engine.floor();
            let err =
                output(engine.eval(&format!("{prefix} read-only lisp tyop net-"))).unwrap_err();
            assert!(err.contains("`tyop`"), "first unknown word is named: {err}");
            assert_eq!(engine.capability(), held, "a bad word changes nothing");
            assert_eq!(engine.floor(), floor);
            assert!(!engine.is_sealed());
            output(engine.eval(&format!("{prefix} read-only lisp"))).unwrap();
            assert_eq!(engine.capability(), held, "combining cannot add authority");
        }
    }

    #[test]
    fn cap_profiles_expand_before_scope_and_shorthand_interpretation() {
        let engine = builtin_engine();
        engine.define_cap_profile("net-example.com", ["urn:cap:lisp", "urn:cap:fs:read:/ws"]);
        engine.define_cap_profile("urn:cap:custom", ["urn:cap:other"]);
        output(engine.eval("cap net-example.com urn:cap:custom")).unwrap();
        assert_eq!(
            engine.capability(),
            Capability::scoped(["urn:cap:lisp", "urn:cap:fs:read:/ws", "urn:cap:other"])
        );
    }

    #[test]
    fn combined_read_only_and_lisp_profiles_allow_reads_but_deny_sinks() {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target")
            .join(format!("cap-profiles-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        std::fs::write(root.join("notes.txt"), "40").unwrap();

        for command in ["cap read-only lisp", "cap seal read-only lisp"] {
            let engine = Engine::new(Kernel::with_meta_renderer(
                Arc::new(ikigai_core::Fallback::new(vec![
                    Arc::new(ikigai_fs::space(&root)),
                    Arc::new(ikigai_lisp::space()),
                ])),
                Arc::new(JsonRenderer),
            ));
            engine.define_cap_profile("read-only", [format!("urn:cap:fs:read:{}", root.display())]);
            engine.define_cap_profile("lisp", ["urn:cap:lisp"]);
            output(engine.eval(command)).unwrap();
            assert_eq!(
                output(engine.eval("source urn:file:notes.txt")).unwrap(),
                "40"
            );
            assert_eq!(output(engine.eval("(+ 40 2)")).unwrap().trim_end(), "42");
            assert_eq!(
                output(engine.eval(r#"(+ 2 (string->number (source "urn:file:notes.txt")))"#))
                    .unwrap()
                    .trim_end(),
                "42"
            );
            for sink in [
                r#"(sink "urn:file:notes.txt" "nope")"#,
                "sink urn:file:notes.txt nope",
            ] {
                let err = output(engine.eval(sink)).expect_err("read-only refuses writes");
                assert!(err.to_ascii_lowercase().contains("denied"), "{sink}: {err}");
            }
            assert_eq!(
                std::fs::read_to_string(root.join("notes.txt")).unwrap(),
                "40"
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn cap_net_shorthand_expands_to_a_net_scope() {
        assert_eq!(
            expand_cap_shorthand("net-example.com"),
            "urn:cap:net:example.com"
        );
        // A full scope passes through unchanged; an empty host is left verbatim.
        assert_eq!(
            expand_cap_shorthand("urn:cap:fs:read:/x"),
            "urn:cap:fs:read:/x"
        );
        assert_eq!(expand_cap_shorthand("net-"), "net-");
    }

    /// ledger #105: a word that is not a `urn:cap:` scope after profile and shorthand
    /// expansion is REFUSED, by name, and the capability is left as it was. Before, a typo
    /// became a scope that grants nothing, and the failure surfaced later as a denial
    /// somewhere else that looked like a capability bug.
    #[test]
    fn cap_refuses_a_word_that_is_not_a_capability_scope() {
        let engine = cal_engine(Capability::root());
        engine.define_cap_profile("freebusy", ["urn:cap:demo:cal:read:freebusy"]);

        let err = output(engine.eval("cap urn:cap:demo:cal:read:detail tyop")).unwrap_err();
        assert!(err.contains("`tyop`"), "the word is named: {err}");
        assert!(err.contains("urn:cap:"), "says what a scope is: {err}");
        assert!(
            err.contains("freebusy"),
            "names the registered profiles: {err}"
        );
        assert!(engine.capability().is_root(), "nothing was narrowed");

        // `cap seal` with a bad word neither narrows nor seals.
        let err = output(engine.eval("cap seal net-"))
            .expect_err("`net-` with no host expands to nothing");
        assert!(err.contains("`net-`"), "{err}");
        assert!(!engine.is_sealed() && engine.capability().is_root());

        // `:load … cap=` takes the same scope grammar (and `ikigai --cap` becomes it).
        let err = output(engine.eval(":load urn:demo:cal cap=urn:cap:x,typo")).unwrap_err();
        assert!(err.contains("`typo`"), "{err}");
        assert!(engine.capability().is_root());

        // The accepted forms are unchanged: a profile, the shorthand, a full scope.
        for ok in [
            "cap freebusy",
            "cap net-example.com",
            "cap urn:cap:demo:cal:read:detail",
        ] {
            output(engine.eval(ok)).unwrap_or_else(|e| panic!("{ok}: {e}"));
            engine.eval("cap reset");
        }
    }

    #[test]
    fn cap_narrows_to_a_host_via_the_net_shorthand() {
        let engine = builtin_engine();
        let out = output(engine.eval("cap net-example.com")).unwrap();
        assert!(out.contains("urn:cap:net:example.com"), "{out}");
    }

    #[test]
    fn trace_annotates_capability_per_node() {
        let root = std::env::temp_dir().join(format!("ikigai-engine-trace-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("a.txt"), b"hi").unwrap();
        let mk = || {
            Engine::new(Kernel::with_meta_renderer(
                Arc::new(ikigai_fs::space(&root)),
                Arc::new(JsonRenderer),
            ))
        };

        // Root session: the tree stays uncluttered — authority is in the header.
        let rooted = output(mk().eval("trace urn:file:a.txt")).unwrap();
        assert!(
            !rooted.contains("cap ✓") && !rooted.contains("cap ✗"),
            "{rooted}"
        );

        // Narrowed to a read that covers the file: the node is marked authorized.
        let e = mk();
        output(e.eval(&format!("cap urn:cap:fs:read:{}", root.display()))).unwrap();
        let ok = output(e.eval("trace urn:file:a.txt")).unwrap();
        assert!(ok.contains("cap ✓"), "{ok}");

        // Narrowed to a scope that does not cover the file: the node is denied.
        let e = mk();
        output(e.eval("cap urn:cap:fs:read:/nonexistent")).unwrap();
        let denied = output(e.eval("trace urn:file:a.txt")).unwrap();
        assert!(denied.contains("cap ✗"), "{denied}");

        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn trace_omits_defaulted_inputs_unless_requested() {
        let make_engine = || {
            let endpoint = FnEndpoint::new("optional", |inv: &Invocation<'_>| {
                inv.trace_note("detail", "kept");
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    b"ok".to_vec(),
                ))
            })
            .with_description(
                Description::new("optional")
                    .verb(Verb::Source)
                    .verb(Verb::Meta)
                    .input(ArgSpec::new("scheme").optional().default_value("light"))
                    .input(ArgSpec::new("style").optional().default_value("wide")),
            );
            Engine::new(Kernel::with_meta_renderer(
                Arc::new(EndpointSpace::new().bind(Exact::new("urn:test:optional"), endpoint)),
                Arc::new(JsonRenderer),
            ))
        };
        let plain = output(make_engine().eval("trace urn:test:optional")).unwrap();
        assert!(!plain.contains("defaulted="), "{plain}");
        assert!(plain.contains("detail=kept"), "{plain}");
        let verbose = output(make_engine().eval("trace --defaults urn:test:optional")).unwrap();
        assert!(verbose.contains("defaulted=scheme,style"), "{verbose}");
        assert!(verbose.contains("detail=kept"), "{verbose}");
        let partial =
            output(make_engine().eval("trace --defaults urn:test:optional scheme=dark")).unwrap();
        assert!(partial.contains("defaulted=style"), "{partial}");
        assert!(!partial.contains("defaulted=scheme"), "{partial}");
        let supplied = output(
            make_engine().eval("trace --defaults urn:test:optional scheme=dark style=compact"),
        )
        .unwrap();
        assert!(!supplied.contains("defaulted="), "{supplied}");
    }

    #[test]
    fn trace_defaults_flag_applies_to_failed_children_too() {
        let inner = FnEndpoint::new("inner", |_inv: &Invocation<'_>| {
            Err(ikigai_core::Error::InvalidArgument {
                name: "x".to_string(),
                detail: "no".to_string(),
            })
        })
        .with_description(
            Description::new("inner")
                .verb(Verb::Source)
                .input(ArgSpec::new("scheme").optional().default_value("light")),
        );
        let outer = ikigai_core::AsyncFnEndpoint::new("outer", |inv| {
            Box::pin(async move {
                inv.issue(Request::new(
                    Verb::Source,
                    Iri::parse("urn:test:inner").unwrap(),
                ))
                .await
            })
        });
        let engine = Engine::new(Kernel::new(Arc::new(
            EndpointSpace::new()
                .bind(Exact::new("urn:test:inner"), inner)
                .bind(Exact::new("urn:test:outer"), outer),
        )));
        for (command, defaults) in [
            ("trace urn:test:outer", false),
            ("trace --defaults urn:test:outer", true),
        ] {
            let text = output(engine.eval(command)).unwrap();
            let child = text
                .lines()
                .find(|line| line.contains("urn:test:inner"))
                .unwrap();
            assert_eq!(child.contains("defaulted=scheme"), defaults, "{text}");
            assert!(child.contains("failed=invalid-argument"), "{text}");
            assert!(text.lines().last().unwrap().contains("error:"), "{text}");
        }
    }

    #[test]
    fn trace_single_source_keeps_the_complete_transcript() {
        #[derive(Default)]
        struct OneSource(Mutex<Option<Arc<dyn Tracer>>>);
        impl Resolver for OneSource {
            fn issue(
                &self,
                request: Request,
            ) -> Result<(Representation, ikigai_resolve::CacheStatus), ikigai_core::Error>
            {
                if let Some(tracer) = &*self.0.lock().unwrap() {
                    tracer.record(TraceEvent {
                        target: request.target.to_string(),
                        thread: "w".into(),
                        started: None,
                        ended: None,
                        cache_hit: false,
                        span: 0,
                        parent: None,
                        capability: None,
                        notes: vec![(ikigai_core::VERB_NOTE.into(), "source".into())],
                    });
                }
                Ok((
                    Representation::new(ReprType::new("text/plain"), b"x".to_vec()),
                    ikigai_resolve::CacheStatus::Miss,
                ))
            }
            fn set_tracer(&self, tracer: Arc<dyn Tracer>) {
                *self.0.lock().unwrap() = Some(tracer);
            }
            fn clear_tracer(&self) {
                *self.0.lock().unwrap() = None;
            }
            fn is_cached(&self, _: &Request, _: &Capability) -> bool {
                false
            }
            fn entries(&self) -> Option<Vec<ikigai_core::SpaceEntry>> {
                None
            }
        }
        let engine = Engine::new(OneSource::default());
        let text = output(engine.eval("trace urn:test:x")).unwrap();
        assert_eq!(text, "trace  urn:test:x\n  client      ikigai repl  ·  capability: root (full authority)\n  transport   embedded · in-process\n\nurn:test:x   ? · computed · w · —   → 1b  x");
    }

    #[test]
    fn trace_resolver_extra_meta_does_not_get_the_answer() {
        struct ExtraMeta(Arc<Kernel>);
        impl Resolver for ExtraMeta {
            fn issue(
                &self,
                request: Request,
            ) -> Result<(Representation, ikigai_resolve::CacheStatus), ikigai_core::Error>
            {
                let kernel = Arc::clone(&self.0);
                std::thread::spawn(move || {
                    if request.verb == Verb::Source {
                        let _ = kernel.issue(Request::new(Verb::Meta, request.target.clone()));
                    }
                    kernel.issue(request)
                })
                .join()
                .unwrap()
            }
            fn set_tracer(&self, tracer: Arc<dyn Tracer>) {
                self.0.set_tracer(tracer);
            }
            fn clear_tracer(&self) {
                self.0.clear_tracer();
            }
            fn is_cached(&self, _: &Request, _: &Capability) -> bool {
                false
            }
            fn entries(&self) -> Option<Vec<ikigai_core::SpaceEntry>> {
                None
            }
        }
        let engine = Engine::new(ExtraMeta(Arc::new(select_kernel())));
        let text = output(engine.eval("trace urn:test:lenient")).unwrap();
        let rows: Vec<_> = text
            .lines()
            .filter(|line| line.contains("urn:test:lenient") && !line.starts_with("trace  "))
            .collect();
        assert_eq!(rows.len(), 2, "{text}");
        assert!(
            rows[0].starts_with("meta ") && !rows[0].contains('→'),
            "{text}"
        );
        assert!(
            rows[1].starts_with("urn:test:lenient") && rows[1].contains('→'),
            "{text}"
        );
    }

    #[test]
    fn trace_old_peer_and_last_matching_root() {
        let event = |span, target: &str, verb: Option<&str>| TraceEvent {
            target: target.into(),
            thread: "w".into(),
            started: None,
            ended: None,
            cache_hit: false,
            span,
            parent: None,
            capability: None,
            notes: verb
                .map(|v| vec![(ikigai_core::VERB_NOTE.into(), v.into())])
                .unwrap_or_default(),
        };
        let repr = Representation::new(ReprType::new("text/plain"), b"x".to_vec());
        let mut out = Vec::new();
        render_trace_tree(
            &[event(0, "urn:test:x", None)],
            &[],
            false,
            false,
            Some((&repr, Verb::Source, "urn:test:x")),
            &mut out,
        );
        assert_eq!(out, ["urn:test:x   ? · computed · w · —   → 1b  x"]);
        out.clear();
        render_trace_tree(
            &[event(0, "urn:test:x", None), event(1, "urn:test:x", None)],
            &[],
            false,
            false,
            Some((&repr, Verb::Source, "urn:test:x")),
            &mut out,
        );
        assert_eq!(
            out,
            [
                "urn:test:x   ? · computed · w · —",
                "urn:test:x   ? · computed · w · —",
                "→ 1b  x"
            ],
            "two roots could have answered, so neither is said to"
        );
        out.clear();
        render_trace_tree(
            &[
                event(0, "urn:test:x", Some("meta")),
                event(1, "urn:test:y", Some("source")),
            ],
            &[],
            false,
            false,
            Some((&repr, Verb::Source, "urn:test:x")),
            &mut out,
        );
        assert_eq!(
            out,
            [
                "meta urn:test:x   ? · computed · w · —",
                "urn:test:y   ? · computed · w · —   → 1b  x"
            ],
            "an alias records the name it rewrote to"
        );
        out.clear();
        render_trace_tree(
            &[event(0, "urn:test:x", Some("source"))],
            &[],
            false,
            false,
            Some((&repr, Verb::Source, "urn:test:x")),
            &mut out,
        );
        assert_eq!(out, ["urn:test:x   ? · computed · w · —   → 1b  x"]);
        out.clear();
        render_trace_tree(
            &[
                event(0, "urn:test:x", Some("source")),
                event(1, "urn:test:y", Some("source")),
                event(2, "urn:test:x", Some("source")),
            ],
            &[],
            false,
            false,
            Some((&repr, Verb::Source, "urn:test:x")),
            &mut out,
        );
        assert!(
            !out[0].contains('→') && !out[1].contains('→') && out[2].contains('→'),
            "{out:#?}"
        );
    }

    #[test]
    fn trace_distinguishes_verbs_and_only_the_answering_root_has_preview() {
        let event = |span, parent, verb: &str| TraceEvent {
            target: "urn:test:item".to_string(),
            thread: "w".to_string(),
            started: None,
            ended: None,
            cache_hit: false,
            span,
            parent,
            capability: None,
            notes: vec![("verb".to_string(), verb.to_string())],
        };
        let events = vec![
            event(0, None, "meta"),
            event(1, None, "source"),
            event(2, Some(1), "sink"),
            event(3, Some(1), "delete"),
        ];
        let repr = Representation::new(ReprType::new("text/plain"), b"answer".to_vec());
        let mut out = Vec::new();
        render_trace_tree(
            &events,
            &[],
            false,
            false,
            Some((&repr, ikigai_core::Verb::Source, "urn:test:item")),
            &mut out,
        );
        assert!(
            out[0].starts_with("meta urn:test:item") && !out[0].contains("→"),
            "{out:#?}"
        );
        assert!(
            out[1].starts_with("urn:test:item")
                && out[1].contains("→ 6b")
                && !out[1].contains("verb="),
            "{out:#?}"
        );
        assert!(out[2].starts_with("├─ sink urn:test:item"), "{out:#?}");
        assert!(out[3].starts_with("└─ delete urn:test:item"), "{out:#?}");
    }

    #[test]
    fn a_hop_that_changes_authority_is_annotated() {
        use ikigai_core::Time;
        // A root under full authority with a child resolved under a *narrower* one —
        // what a mount clamp against a remote principal produces.
        let ev =
            |target: &str, span: u64, parent: Option<u64>, cap: Option<Vec<String>>| TraceEvent {
                target: target.to_string(),
                thread: "w".to_string(),
                started: Some(Time::from_millis(0)),
                ended: Some(Time::from_millis(0)),
                cache_hit: false,
                span,
                parent,
                capability: cap,
                notes: Vec::new(),
            };
        let events = vec![
            {
                let mut event = ev("urn:local:mount", 0, None, None);
                event
                    .notes
                    .push((ikigai_core::VERB_NOTE.into(), "source".into()));
                event
            },
            ev(
                "urn:remote:leaf",
                1,
                Some(0),
                Some(vec!["urn:cap:fs:read".to_string()]),
            ),
        ];
        let repr = Representation::new(ReprType::new("text/plain"), b"x".to_vec());
        let mut out = Vec::new();
        render_trace_tree(
            &events,
            &[],
            false,
            false,
            Some((&repr, ikigai_core::Verb::Source, "urn:local:mount")),
            &mut out,
        );

        // The root stays uncluttered; the child, whose authority differs, names it.
        assert!(!out[0].contains("· cap"), "root uncluttered: {out:#?}");
        assert!(
            out[1].contains("· cap ↓ urn:cap:fs:read"),
            "the attenuated hop is annotated: {out:#?}"
        );
    }

    /// ledger #1157: a node the capability floor DENIED rendered `cap ✓` under a scoped
    /// session — the mark meant "unchanged from the parent" and read as "authorized".
    /// Pinned on the rendered line itself: the denial shows in the cap column, both for
    /// a uniform node and for an attenuated hop, and an allowed sibling keeps its `✓`.
    #[test]
    fn a_denied_node_never_renders_as_authorized() {
        use ikigai_core::Time;
        let ev =
            |target: &str, span: u64, parent: Option<u64>, cap: &[&str], denied: bool| TraceEvent {
                target: target.to_string(),
                thread: "w".to_string(),
                started: Some(Time::from_millis(0)),
                ended: Some(Time::from_millis(0)),
                cache_hit: false,
                span,
                parent,
                capability: Some(cap.iter().map(|s| s.to_string()).collect()),
                notes: if denied {
                    vec![(ikigai_core::DENIED_NOTE.to_string(), "fs".to_string())]
                } else {
                    Vec::new()
                },
            };
        let session = ["urn:cap:fs:read:/a", "urn:cap:fs:read:/b"];
        let events = vec![
            ev("urn:test:compose", 0, None, &session, false),
            ev("urn:test:allowed", 1, Some(0), &session, false),
            ev("urn:test:refused", 2, Some(0), &session, true),
            ev(
                "urn:test:narrowed",
                3,
                Some(0),
                &["urn:cap:fs:read:/a"],
                true,
            ),
        ];
        let mut out = Vec::new();
        render_trace_tree(&events, &[], true, false, None, &mut out);

        assert!(out[1].contains("· cap ✓"), "allowed keeps ✓: {out:#?}");
        assert!(
            out[2].contains("denied") && out[2].contains("· cap ✗") && !out[2].contains("✓"),
            "a denied node is not marked authorized: {out:#?}"
        );
        assert!(
            out[3].contains("· cap ↓ urn:cap:fs:read:/a ✗"),
            "a denied attenuated hop names the refused scopes: {out:#?}"
        );
    }

    #[test]
    fn trace_tree_reconstructs_the_real_execution_from_span_links() {
        use ikigai_core::Time;
        // Synthetic recording of a `compose` run: a root (no parent) that fanned out
        // three markers on workers, the last of which (`about`) itself sourced a
        // cached `toUpper` — a grandchild. The renderer must rebuild this tree purely
        // from the (span, parent) edges, regardless of record order.
        let ev =
            |target: &str, thread: &str, span: u64, parent: Option<u64>, hit: bool| TraceEvent {
                target: target.to_string(),
                thread: thread.to_string(),
                started: Some(Time::from_millis(0)),
                ended: Some(Time::from_millis(2)),
                cache_hit: hit,
                span,
                parent,
                capability: None,
                notes: Vec::new(),
            };
        let events = vec![
            ev("urn:test:upper", "ikigai-sched-0", 4, Some(3), true), // grandchild, out of order
            {
                let mut event = ev("urn:test:compose", "main", 0, None, false);
                event
                    .notes
                    .push((ikigai_core::VERB_NOTE.into(), "source".into()));
                event
            },
            ev("urn:demo:wrap", "ikigai-sched-1", 1, Some(0), false),
            ev("urn:demo:greet", "ikigai-sched-2", 2, Some(0), false),
            ev("urn:data:about", "ikigai-sched-0", 3, Some(0), false),
        ];
        let repr = Representation::new(ReprType::new("text/plain"), b"assembled".to_vec());
        let mut out = Vec::new();
        render_trace_tree(
            &events,
            &[],
            false,
            false,
            Some((&repr, ikigai_core::Verb::Source, "urn:test:compose")),
            &mut out,
        );

        // Root first, carrying the assembled result and its worker/timing.
        assert!(out[0].contains("urn:test:compose"), "{out:#?}");
        assert!(
            out[0].contains("· main ·") && out[0].contains("→ 9b"),
            "{out:#?}"
        );
        // The three fanned-out markers nest directly under the root, on their workers.
        assert!(out[1].starts_with("├─ urn:demo:wrap") && out[1].contains("ikigai-sched-1"));
        assert!(
            out[3].starts_with("└─ urn:data:about"),
            "last sibling: {out:#?}"
        );
        // The grandchild nests one level deeper under `about` and shows as a cache hit.
        assert!(
            out[4].starts_with("   └─ urn:test:upper") && out[4].contains("cached"),
            "grandchild indented under about: {out:#?}"
        );
    }

    /// ledger #1063: a node that RAN and failed is labeled `failed`, not `computed`; and when
    /// the ROOT fails, the collected tree is rendered above the error line instead of dropped.
    #[test]
    fn trace_labels_a_failed_node_and_keeps_the_tree_when_the_root_fails() {
        let inner = FnEndpoint::new("inner", |_inv: &Invocation<'_>| {
            Err(ikigai_core::Error::InvalidArgument {
                name: "x".to_string(),
                detail: "no".to_string(),
            })
        });
        // `outer` propagates the child's failure; `rescue` swallows it and answers anyway.
        let outer = ikigai_core::AsyncFnEndpoint::new("outer", |inv| {
            Box::pin(async move {
                let iri = Iri::parse("urn:test:inner").unwrap();
                inv.issue(Request::new(Verb::Source, iri)).await
            })
        });
        let rescue = ikigai_core::AsyncFnEndpoint::new("rescue", |inv| {
            Box::pin(async move {
                let iri = Iri::parse("urn:test:inner").unwrap();
                let said = match inv.issue(Request::new(Verb::Source, iri)).await {
                    Ok(_) => "inner answered",
                    Err(_) => "rescued",
                };
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    said.as_bytes().to_vec(),
                ))
            })
        });
        let engine = Engine::new(Kernel::new(Arc::new(
            EndpointSpace::new()
                .bind(Exact::new("urn:test:inner"), inner)
                .bind(Exact::new("urn:test:outer"), outer)
                .bind(Exact::new("urn:test:rescue"), rescue),
        )));
        let text = |cmd: &str| match engine.eval(cmd) {
            Action::Output(entry) => entry.result.unwrap(),
            _ => panic!("expected Action::Output"),
        };
        let row = |out: &str, iri: &str| -> String {
            out.lines()
                .find(|l| {
                    l.trim_start_matches(['├', '└', '│', '─', ' '])
                        .starts_with(&format!("{iri} "))
                })
                .unwrap_or_else(|| panic!("no row for {iri}: {out}"))
                .to_string()
        };

        // The root survives its child's failure: the child is `failed`, the root `computed`.
        let rescued = text("trace urn:test:rescue");
        let child = row(&rescued, "urn:test:inner");
        assert!(child.contains(" · failed · "), "{rescued}");
        assert!(!child.contains(" · computed · "), "{rescued}");
        assert!(
            child.contains("failed=invalid-argument"),
            "the kind is noted: {rescued}"
        );
        assert!(
            row(&rescued, "urn:test:rescue").contains(" · computed · "),
            "{rescued}"
        );

        // The root fails: the tree is still there, both nodes `failed`, then the error.
        let failed = text("trace urn:test:outer");
        assert!(
            row(&failed, "urn:test:outer").contains(" · failed · "),
            "{failed}"
        );
        assert!(
            row(&failed, "urn:test:inner").contains(" · failed · "),
            "{failed}"
        );
        let last = failed.lines().last().unwrap();
        assert!(
            last.contains("error:"),
            "the error line closes the trace: {failed}"
        );
    }

    /// ledger #983 part 1: with the picture hint on, a `source` answering `image/*` prints a
    /// line naming it, not the bytes; off (the default, and any piped face) prints the bytes.
    #[test]
    fn a_picture_answer_is_named_not_printed_when_the_face_asks() {
        let pic = |media: &'static str| {
            FnEndpoint::new("pic", move |_inv: &Invocation<'_>| {
                Ok(Representation::new(
                    ReprType::new(media),
                    b"<svg xmlns='http://www.w3.org/2000/svg'/>".to_vec(),
                ))
            })
        };
        let engine = Engine::new(Kernel::new(Arc::new(
            EndpointSpace::new()
                .bind(Exact::new("urn:test:svg"), pic("image/svg+xml"))
                .bind(Exact::new("urn:test:png"), pic("image/png"))
                .bind(Exact::new("urn:test:text"), pic("text/plain")),
        )));
        let text = |cmd: &str| match engine.eval(cmd) {
            Action::Output(entry) => entry.result.unwrap(),
            _ => panic!("expected Action::Output"),
        };
        assert!(
            text("source urn:test:svg").starts_with("<svg"),
            "off by default"
        );
        engine.set_picture_hint(true);
        let svg = text("source urn:test:svg");
        assert!(
            svg.starts_with("a picture (image/svg+xml, 41 bytes)")
                && svg.contains("`show urn:test:svg`"),
            "{svg}"
        );
        let png = text("source urn:test:png");
        assert!(png.contains("image/png") && !png.contains("show"), "{png}");
        assert!(
            text("source urn:test:text").starts_with("<svg"),
            "not a picture: printed"
        );
        engine.set_picture_hint(false);
        assert!(
            text("source urn:test:svg").starts_with("<svg"),
            "a piped face gets the bytes"
        );
    }

    #[test]
    fn cap_attenuates_the_session_and_endpoints_observe_it() {
        // An endpoint that projects on the session capability — full detail vs a
        // minimized view, exactly like urn:personal:calendar.
        let cal = FnEndpoint::new("cal", |inv: &Invocation<'_>| {
            let body = if inv.capability.allows("urn:cap:demo:cal:read:detail") {
                "DETAIL"
            } else {
                "freebusy"
            };
            Ok(Representation::new(
                ReprType::new("text/plain"),
                body.as_bytes().to_vec(),
            ))
        });
        let space = EndpointSpace::new().bind(Exact::new("urn:demo:cal"), cal);
        let engine = Engine::with_identity(
            Kernel::with_meta_renderer(Arc::new(space), Arc::new(JsonRenderer)),
            Capability::root(),
        );
        // Identity (root) sees detail.
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "DETAIL"
        );
        // Give it up: narrow to the free/busy scope only.
        engine.eval("cap urn:cap:demo:cal:read:freebusy");
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "freebusy"
        );
        // You cannot widen back by asking for detail — attenuation only narrows.
        engine.eval("cap urn:cap:demo:cal:read:detail");
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "freebusy"
        );
        // Reset returns to identity (root) — the owner-only move.
        engine.eval("cap reset");
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "DETAIL"
        );
    }

    /// ledger #1077, pinned: `login` never names a principal its floor could not act as.
    #[test]
    fn login_never_names_a_principal_the_floor_cannot_act_as() {
        let alice = Capability::scoped(["urn:cap:x".to_string()])
            .with_principal("urn:example:alice")
            .unwrap();
        // A root floor acts as anyone: the name passes.
        let engine = builtin_engine();
        engine.login(alice.clone());
        assert_eq!(engine.capability().principal(), Some("urn:example:alice"));
        // An anonymous scoped floor (a sealed hand-off) cannot gain one.
        let floor = Capability::scoped(["urn:cap:x".to_string()]);
        let kernel = Kernel::new(Arc::new(EndpointSpace::new()));
        let engine = Engine::with_identity(kernel, floor);
        engine.login(alice.clone());
        assert_eq!(engine.capability().principal(), None);
        // A floor naming bob stays bob, whatever login names.
        let bob = Capability::scoped(["urn:cap:x".to_string()])
            .with_principal("urn:example:bob")
            .unwrap();
        let engine = Engine::with_identity(Kernel::new(Arc::new(EndpointSpace::new())), bob);
        engine.login(alice);
        assert_eq!(engine.capability().principal(), Some("urn:example:bob"));
    }

    /// ledger #1154: the same guarantee through the TYPED forms a person (or a script, or
    /// whoever holds a handed-off session) can actually spell — `login <scopes…>` and
    /// `sink urn:host:login <scopes…>` — not just the `Engine::login` API. A principal scope
    /// typed at login is a CLAIM, and a floor that cannot act as that principal never
    /// names it: under an anonymous scoped floor and after `cap seal`, the session stays
    /// anonymous (`principal()` None, `acts_as` false). Under a ROOT floor the name passes,
    /// and that is no escalation: root already acts as everyone, and the named session is
    /// strictly narrower than the root it came from.
    #[test]
    fn a_typed_principal_at_login_is_never_named_by_a_floor_that_cannot_act_as_it() {
        const ALICE: &str = "urn:example:alice";
        let claim = format!("urn:cap:principal:{ALICE} urn:cap:x");
        let forms = [
            format!("login {claim}"),
            format!("sink urn:host:login {claim}"),
        ];
        let anonymous = |engine: &Engine, how: &str| {
            let cap = engine.capability();
            assert_eq!(cap.principal(), None, "{how}: no principal named");
            assert!(!cap.acts_as(ALICE), "{how}: does not act as alice");
            assert!(
                cap.allows("urn:cap:x"),
                "{how}: the floor's grant still holds"
            );
        };
        for form in &forms {
            // An anonymous scoped floor (an engine opened with a scoped identity).
            let engine = Engine::with_identity(
                Kernel::new(Arc::new(EndpointSpace::new())),
                Capability::scoped(["urn:cap:x".to_string()]),
            );
            output(engine.eval(form)).unwrap();
            anonymous(&engine, &format!("scoped floor, `{form}`"));

            // A root session narrowed, then SEALED — the hand-off — then typed at.
            let engine = builtin_engine();
            output(engine.eval("cap urn:cap:x")).unwrap();
            output(engine.eval("cap seal")).unwrap();
            assert!(engine.is_sealed());
            output(engine.eval(form)).unwrap_err();
            anonymous(&engine, &format!("sealed, `{form}`"));
            // …and neither `cap reset` nor `logout` recovers a name or root.
            output(engine.eval("cap reset")).unwrap();
            anonymous(&engine, &format!("sealed then reset, `{form}`"));
            output(engine.eval("logout")).unwrap_err();
            anonymous(&engine, &format!("sealed then logout, `{form}`"));

            // A root floor: the name passes, and the session is NARROWER than root —
            // it acts as alice and no one else, and holds only what was typed.
            let engine = builtin_engine();
            output(engine.eval(form)).unwrap();
            let cap = engine.capability();
            assert_eq!(cap.principal(), Some(ALICE), "root floor, `{form}`");
            assert!(cap.acts_as(ALICE) && !cap.acts_as("urn:example:bob"));
            assert!(cap.scopes().is_some(), "no longer root");
            assert!(!cap.allows("urn:cap:y"), "nothing beyond what was typed");
        }
    }

    #[test]
    fn login_sets_a_scoped_identity_that_reset_returns_to() {
        // Same capability-projecting endpoint as above.
        let cal = FnEndpoint::new("cal", |inv: &Invocation<'_>| {
            let body = if inv.capability.allows("urn:cap:demo:cal:read:detail") {
                "DETAIL"
            } else {
                "freebusy"
            };
            Ok(Representation::new(
                ReprType::new("text/plain"),
                body.as_bytes().to_vec(),
            ))
        });
        let space = EndpointSpace::new().bind(Exact::new("urn:demo:cal"), cal);
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ));

        // Anonymous (root) identity sees detail.
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "DETAIL"
        );

        // Log in as a scoped identity (the browser passkey flow mints one like this).
        engine.login(Capability::root().attenuate(["urn:cap:demo:cal:read:freebusy".to_string()]));
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "freebusy"
        );

        // `cap reset` returns to the *logged-in* identity, not root — the scope holds.
        engine.eval("cap urn:cap:nonexistent"); // narrow further, then reset
        engine.eval("cap reset");
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "freebusy"
        );

        // Logout drops back to the anonymous (root) default.
        engine.logout();
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "DETAIL"
        );
    }

    #[test]
    fn login_and_logout_drive_the_session_as_resources_and_commands() {
        let cal = FnEndpoint::new("cal", |inv: &Invocation<'_>| {
            let body = if inv.capability.allows("urn:cap:demo:cal:read:detail") {
                "DETAIL"
            } else {
                "freebusy"
            };
            Ok(Representation::new(
                ReprType::new("text/plain"),
                body.as_bytes().to_vec(),
            ))
        });
        let space = EndpointSpace::new().bind(Exact::new("urn:demo:cal"), cal);
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ));

        // Anonymous (root) sees detail.
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "DETAIL"
        );

        // The `login` COMMAND scopes the session to the minted scopes.
        engine.eval("login urn:cap:demo:cal:read:freebusy");
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "freebusy"
        );

        // The `logout` COMMAND returns to anonymous.
        engine.eval("logout");
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "DETAIL"
        );

        // The same via the RESOURCE form `sink urn:host:login <scope…>` — login is
        // addressable, not just a command (the shape a remote session layer handles).
        engine.eval("sink urn:host:login urn:cap:demo:cal:read:freebusy");
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "freebusy"
        );
        engine.eval("sink urn:host:logout");
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "DETAIL"
        );
    }

    /// A kernel whose `urn:demo:cal` projects on the session capability (DETAIL only to a
    /// holder of `urn:cap:demo:cal:read:detail`), for the seal and identity-floor tests.
    fn cal_engine(identity: Capability) -> Engine {
        let cal = FnEndpoint::new("cal", |inv: &Invocation<'_>| {
            let body = if inv.capability.allows("urn:cap:demo:cal:read:detail") {
                "DETAIL"
            } else {
                "freebusy"
            };
            Ok(Representation::new(
                ReprType::new("text/plain"),
                body.as_bytes().to_vec(),
            ))
        });
        let space = EndpointSpace::new().bind(Exact::new("urn:demo:cal"), cal);
        Engine::with_identity(
            Kernel::with_meta_renderer(Arc::new(space), Arc::new(JsonRenderer)),
            identity,
        )
    }

    /// ledger #734 (e1): an engine STARTED scoped logs out to that identity, not root.
    #[test]
    fn a_scoped_identity_logs_out_to_itself_not_root() {
        let scoped = Capability::scoped(["urn:cap:demo:cal:read:freebusy".to_string()]);
        let engine = cal_engine(scoped.clone());
        assert_eq!(engine.floor(), scoped);
        engine.eval("logout");
        assert_eq!(
            engine.capability(),
            scoped,
            "`logout` widened a scoped session"
        );
        assert_eq!(engine.identity(), scoped);
        engine.eval("sink urn:host:logout");
        assert_eq!(engine.capability(), scoped);
        engine.logout();
        assert_eq!(engine.capability(), scoped);
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "freebusy"
        );
        assert!(!engine.is_sealed(), "a scoped start is bounded, not sealed");
    }

    /// ledger #734 (e1b): `login` on a scoped engine cannot mint a scope the engine never
    /// held, and the reply NAMES what it refused rather than dropping it silently.
    #[test]
    fn a_scoped_identity_cannot_log_in_above_itself() {
        let engine = cal_engine(Capability::scoped([
            "urn:cap:demo:read".to_string(),
            "urn:cap:demo:cal:read:freebusy".to_string(),
        ]));
        let reply = output(engine.eval("login urn:cap:demo:read urn:cap:secret:read")).unwrap();
        assert!(
            !engine.capability().allows("urn:cap:secret:read"),
            "a scoped session minted a scope it never held by typing `login`"
        );
        assert_eq!(
            reply,
            "logged in — capability: urn:cap:demo:read — not granted, above the floor: \
             urn:cap:secret:read"
        );
        // The Rust API is clamped the same way: root becomes the floor itself.
        engine.login(Capability::root());
        assert_eq!(engine.capability(), engine.floor());
    }

    /// ledger #734 (e1c), answered by sealing: a SEALED root session cannot widen with
    /// `logout`, `login` or `cap reset`, and every identity reply says it is sealed.
    #[test]
    fn a_sealed_session_cannot_widen_by_any_verb() {
        let engine = cal_engine(Capability::root());
        assert_eq!(
            output(engine.eval("cap net-example.com")).unwrap(),
            "narrowed — capability: urn:cap:net:example.com"
        );
        let sealed = output(engine.eval("cap seal")).unwrap();
        assert_eq!(
            sealed,
            "sealed — capability: urn:cap:net:example.com · sealed (this is the floor: \
             `cap reset` cannot rise above it, and `login` and `logout` are refused)"
        );
        assert!(engine.is_sealed());
        let floor = Capability::scoped(["urn:cap:net:example.com".to_string()]);
        assert_eq!(engine.floor(), floor);

        engine.eval("logout");
        assert_eq!(
            engine.capability(),
            floor,
            "a sealed session widened via `logout`"
        );
        engine.eval("sink urn:host:logout");
        assert_eq!(engine.capability(), floor);

        engine.eval("cap reset");
        assert_eq!(
            engine.capability(),
            floor,
            "a sealed session widened via `cap reset`"
        );

        let login = output(engine.eval("login urn:cap:demo:cal:read:detail")).unwrap_err();
        assert!(!engine.capability().allows("urn:cap:demo:cal:read:detail"));
        assert!(login.contains("sealed"), "{login}");
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "freebusy"
        );
        engine.eval("sink urn:host:login urn:cap:demo:cal:read:detail");
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "freebusy"
        );

        // A narrower `cap` under the seal is still reversible, but only back to the floor.
        engine.eval("logout");
        assert_eq!(
            output(engine.eval("cap urn:cap:other")).unwrap(),
            "narrowed — capability: empty (no scopes granted) · sealed at urn:cap:net:example.com"
        );
        engine.eval("cap reset");
        assert_eq!(engine.capability(), floor);

        // Sealing again can only lower the floor.
        engine.eval("cap seal urn:cap:other");
        assert_eq!(engine.floor(), Capability::scoped(Vec::<String>::new()));
        engine.eval("logout");
        assert_eq!(
            engine.capability(),
            Capability::scoped(Vec::<String>::new())
        );
    }

    /// ledger #3082: once sealed, the typed `login` and `logout` are refused in a plain
    /// sentence, in the command form and the resource form alike, and nothing moves: a person
    /// at a door cannot narrow a session by accident and leave it locked down.
    #[test]
    fn a_sealed_session_refuses_login_and_logout_and_keeps_its_capability() {
        const FREEBUSY: &str = "urn:cap:demo:cal:read:freebusy";
        const DETAIL: &str = "urn:cap:demo:cal:read:detail";
        let floor = Capability::scoped([FREEBUSY.to_string(), DETAIL.to_string()]);
        let engine = cal_engine(Capability::root());
        output(engine.eval(&format!("cap {FREEBUSY} {DETAIL}"))).unwrap();
        engine.seal();
        assert!(engine.is_sealed());

        // A login naming a scope the floor grants is the one that used to narrow.
        let refusals = [
            (format!("login {FREEBUSY}"), "login"),
            (format!("sink urn:host:login {FREEBUSY}"), "login"),
            ("logout".to_string(), "logout"),
            ("sink urn:host:logout".to_string(), "logout"),
        ];
        for (line, word) in &refusals {
            assert_eq!(
                output(engine.eval(line)).unwrap_err(),
                format!(
                    "this session is sealed, so {word} is refused: its authority was fixed by \
                     the host"
                ),
                "`{line}` was not refused"
            );
            assert_eq!(engine.capability(), floor, "`{line}` moved the capability");
            assert_eq!(engine.identity(), floor, "`{line}` moved the identity");
            assert_eq!(engine.floor(), floor, "`{line}` moved the floor");
            assert_eq!(
                output(engine.eval("source urn:demo:cal")).unwrap(),
                "DETAIL",
                "`{line}` changed what the session reads"
            );
        }

        // A refused `logout` does not undo a narrower `cap` either; `cap reset` still does.
        output(engine.eval(&format!("cap {FREEBUSY}"))).unwrap();
        let narrowed = Capability::scoped([FREEBUSY.to_string()]);
        for (line, _) in &refusals {
            output(engine.eval(line)).unwrap_err();
            assert_eq!(engine.capability(), narrowed, "`{line}` moved a `cap`");
        }
        output(engine.eval("cap reset")).unwrap();
        assert_eq!(engine.capability(), floor);
    }

    /// ledger #3082: bare `login` changes nothing, so a sealed session still answers it with
    /// the same report `cap` gives.
    #[test]
    fn bare_login_still_reports_a_sealed_session() {
        let engine = cal_engine(Capability::root());
        output(engine.eval("cap seal net-example.com")).unwrap();
        let report = output(engine.eval("cap")).unwrap();
        assert!(report.contains("sealed"), "{report}");
        assert_eq!(output(engine.eval("login")).unwrap(), report);
        assert_eq!(output(engine.eval("sink urn:host:login")).unwrap(), report);
    }

    /// ledger #3082: the other half. A session that was never sealed, at a root or a scoped
    /// floor, still narrows with `login` and restores with `logout`, by either form.
    #[test]
    fn an_unsealed_session_still_narrows_with_login_and_restores_with_logout() {
        const FREEBUSY: &str = "urn:cap:demo:cal:read:freebusy";
        const DETAIL: &str = "urn:cap:demo:cal:read:detail";
        let floors = [
            Capability::root(),
            Capability::scoped([FREEBUSY.to_string(), DETAIL.to_string()]),
        ];
        let forms = [
            (format!("login {FREEBUSY}"), "logout"),
            (
                format!("sink urn:host:login {FREEBUSY}"),
                "sink urn:host:logout",
            ),
        ];
        for floor in floors {
            for (login, logout) in &forms {
                let engine = cal_engine(floor.clone());
                assert_eq!(
                    output(engine.eval(login)).unwrap(),
                    format!("logged in — capability: {FREEBUSY}")
                );
                assert_eq!(
                    engine.capability(),
                    Capability::scoped([FREEBUSY.to_string()])
                );
                assert_eq!(
                    output(engine.eval("source urn:demo:cal")).unwrap(),
                    "freebusy"
                );
                output(engine.eval(logout)).unwrap();
                assert_eq!(engine.capability(), floor, "`{logout}` did not restore");
                assert_eq!(
                    output(engine.eval("source urn:demo:cal")).unwrap(),
                    "DETAIL"
                );
                assert!(!engine.is_sealed());
            }
        }
    }

    /// `cap seal <scopes|profile>` narrows and seals in one line; the profile form reads
    /// the host's registered profiles exactly as `cap` does.
    #[test]
    fn cap_seal_with_scopes_or_a_profile_narrows_then_seals() {
        let engine = cal_engine(Capability::root());
        engine.define_cap_profile("freebusy", ["urn:cap:demo:cal:read:freebusy"]);
        output(engine.eval("cap seal freebusy")).unwrap();
        let freebusy = Capability::scoped(["urn:cap:demo:cal:read:freebusy".to_string()]);
        assert_eq!(engine.capability(), freebusy);
        assert_eq!(engine.floor(), freebusy);
        engine.eval("logout");
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "freebusy"
        );

        let other = cal_engine(Capability::root());
        output(other.eval("cap seal net-example.com")).unwrap();
        assert_eq!(
            other.floor(),
            Capability::scoped(["urn:cap:net:example.com".to_string()])
        );
        assert_eq!(
            output(other.eval("cap")).unwrap(),
            "capability: urn:cap:net:example.com · sealed (this is the floor: `cap reset` \
             cannot rise above it, and `login` and `logout` are refused)"
        );
    }

    /// The other half of e1c, pinned because the demos depend on it: an UNSEALED root
    /// session's narrowing is reversible by `logout`, `login` and `cap reset`, and the
    /// replies are byte-identical to before the seal existed.
    #[test]
    fn an_unsealed_root_session_narrows_reversibly() {
        let engine = cal_engine(Capability::root());
        engine.eval("cap net-example.com");
        assert_eq!(
            output(engine.eval("logout")).unwrap(),
            "logged out — capability: root (full authority)"
        );
        assert!(engine.capability().is_root());
        engine.eval("cap net-example.com");
        assert_eq!(
            output(engine.eval("login urn:cap:demo:cal:read:detail")).unwrap(),
            "logged in — capability: urn:cap:demo:cal:read:detail"
        );
        assert_eq!(
            output(engine.eval("source urn:demo:cal")).unwrap(),
            "DETAIL"
        );
        engine.eval("logout");
        engine.eval("cap net-example.com");
        assert_eq!(
            output(engine.eval("cap reset")).unwrap(),
            "reset to identity — capability: root (full authority)"
        );
        assert!(!engine.is_sealed());
        assert!(engine.floor().is_root());
    }

    /// The runbook's two narrow/reset sequences (ikigai-runbook `src/lib.rs`, the
    /// capability demo: `cap read-only` → `cap reset`, then `cap urn:cap:net:httpbin.org`
    /// → `cap reset`), replayed with their replies — unchanged by the seal.
    #[test]
    fn the_runbook_narrow_reset_sequences_replay_unchanged() {
        let engine = cal_engine(Capability::root());
        engine.define_cap_profile("read-only", ["urn:cap:fs:read:/ws"]);
        let replies: Vec<String> = [
            "cap read-only",
            "cap reset",
            "cap urn:cap:net:httpbin.org",
            "cap reset",
        ]
        .iter()
        .map(|line| output(engine.eval(line)).unwrap())
        .collect();
        assert_eq!(
            replies,
            [
                "narrowed — capability: urn:cap:fs:read:/ws",
                "reset to identity — capability: root (full authority)",
                "narrowed — capability: urn:cap:net:httpbin.org",
                "reset to identity — capability: root (full authority)",
            ]
        );
        assert!(engine.capability().is_root());
    }

    /// The tutorial's `cap reset` ("back to the session's identity"): the grammar
    /// chapter's narrow/reset, and the spreadsheet chapter's narrow to a scenario and back.
    #[test]
    fn the_tutorial_cap_reset_examples_replay_unchanged() {
        let engine = cal_engine(Capability::root());
        assert_eq!(
            output(engine.eval("cap urn:cap:iki:tutorial:sheet:scenario:bob")).unwrap(),
            "narrowed — capability: urn:cap:iki:tutorial:sheet:scenario:bob"
        );
        assert_eq!(
            output(engine.eval("cap reset")).unwrap(),
            "reset to identity — capability: root (full authority)"
        );
        assert_eq!(
            output(engine.eval("cap urn:cap:kernel:listen")).unwrap(),
            "narrowed — capability: urn:cap:kernel:listen"
        );
        assert_eq!(
            output(engine.eval("cap reset")).unwrap(),
            "reset to identity — capability: root (full authority)"
        );
    }

    /// The web demo's sign-in and sign-out on its ROOT engine (`Engine::new`): the page
    /// sinks `urn:host:login` with the passkey's three workspace scopes, then
    /// `urn:host:logout` — unchanged by the seal.
    #[test]
    fn the_web_demo_sign_in_and_out_replays_unchanged() {
        let engine = cal_engine(Capability::root());
        assert_eq!(
            output(engine.eval(
                "sink urn:host:login urn:cap:fs:read:ws/abc urn:cap:fs:write:ws/abc \
                 urn:cap:fs:delete:ws/abc"
            ))
            .unwrap(),
            "logged in — capability: urn:cap:fs:delete:ws/abc, urn:cap:fs:read:ws/abc, \
             urn:cap:fs:write:ws/abc"
        );
        assert_eq!(
            output(engine.eval("sink urn:host:logout")).unwrap(),
            "logged out — capability: root (full authority)"
        );
        assert!(engine.capability().is_root());
    }

    #[test]
    fn config_assignment_parses_the_property() {
        assert_eq!(
            parse_config_assignment("keybindings=emacs").unwrap(),
            ("keybindings", "emacs".to_string())
        );
        // Quotes and surrounding whitespace are trimmed.
        assert_eq!(
            parse_config_assignment("  keybindings = \"vi\" ").unwrap(),
            ("keybindings", "vi".to_string())
        );
    }

    #[test]
    fn config_assignment_rejects_bad_input() {
        assert!(parse_config_assignment("keybindings")
            .unwrap_err()
            .contains("usage"));
        // An unknown key — including the `keybinds` misspelling — is rejected.
        assert!(parse_config_assignment("keybinds=emacs")
            .unwrap_err()
            .contains("unknown property"));
        assert!(parse_config_assignment("theme=dark")
            .unwrap_err()
            .contains("unknown property"));
        assert!(parse_config_assignment("keybindings=")
            .unwrap_err()
            .contains("needs a value"));
    }

    #[test]
    fn cache_command_probes_without_resolving() {
        let engine = builtin_engine();
        // Not cached — and probing must not resolve/cache the target itself.
        assert_eq!(
            output(engine.eval("cache urn:test:upper hi")).unwrap(),
            "not cached"
        );
        assert_eq!(
            output(engine.eval("cache urn:test:upper hi")).unwrap(),
            "not cached"
        );
        // After resolving, the same request is a hit.
        output(engine.eval("source urn:test:upper hi")).unwrap();
        assert_eq!(
            output(engine.eval("cache urn:test:upper hi")).unwrap(),
            "cached"
        );
        // A different argument identity is still a miss.
        assert_eq!(
            output(engine.eval("cache urn:test:upper bye")).unwrap(),
            "not cached"
        );
    }

    #[test]
    fn cache_command_rejects_a_pipeline() {
        let err =
            output(builtin_engine().eval("cache urn:test:upper hi | urn:test:upper")).unwrap_err();
        assert!(err.contains("single resource"), "got: {err}");
    }

    #[test]
    fn cache_command_carries_no_cache_tag() {
        // The probe is not a resolution, so it reports no cache outcome of its own.
        assert_eq!(
            entry(builtin_engine().eval("cache urn:test:upper hi"))
                .cache
                .label(),
            None
        );
    }

    #[test]
    fn cache_reports_an_uncacheable_result() {
        // No `.cacheable()` → `Expiry::Always` → never cached, recomputes each time.
        let now = FnEndpoint::new("now", |_inv: &Invocation<'_>| {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                b"tick".to_vec(),
            ))
        });
        let space = EndpointSpace::new().bind(Exact::new("urn:test:now"), now);
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ));
        assert_eq!(
            entry(engine.eval("source urn:test:now"))
                .cache
                .label()
                .as_deref(),
            Some("uncacheable")
        );
        assert_eq!(
            entry(engine.eval("source urn:test:now"))
                .cache
                .label()
                .as_deref(),
            Some("uncacheable")
        );
    }

    #[test]
    fn cache_summarises_a_multi_stage_pipeline() {
        let engine = list_engine();
        let first = entry(engine.eval("source urn:test:upper hi | urn:test:reverse"));
        assert_eq!(first.cache.label().as_deref(), Some("2 computed"));
        let second = entry(engine.eval("source urn:test:upper hi | urn:test:reverse"));
        assert_eq!(second.cache.label().as_deref(), Some("2 cached"));
    }

    #[test]
    fn non_resolving_commands_have_no_cache_label() {
        let engine = builtin_engine();
        assert_eq!(entry(engine.eval("list")).cache.label(), None);
        assert_eq!(entry(engine.eval("frobnicate")).cache.label(), None);
    }

    /// An engine with a *volatile* source (uncacheable, like a live fetch) and a
    /// *stable* one (cacheable, like the catalog), plus the cacheable `toUpper`
    /// transform — to prove cacheability flows down the pipe.
    fn inheritance_engine() -> Engine {
        let volatile = FnEndpoint::new("volatile", |_: &Invocation<'_>| {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                b"data".to_vec(),
            )) // no .cacheable()
        });
        let stable = FnEndpoint::new("stable", |_: &Invocation<'_>| {
            Ok(Representation::new(ReprType::new("text/plain"), b"data".to_vec()).cacheable())
        });
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:test:volatile"), volatile)
            .bind(Exact::new("urn:test:stable"), stable)
            .bind(Exact::new("urn:test:upper"), builtins::to_upper());
        Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ))
    }

    #[test]
    fn a_transform_inherits_its_pipe_sources_cacheability() {
        let engine = inheritance_engine();
        // Volatile upstream: the transform can't be cached either — both stages
        // recompute every run (the live-fetch case).
        let v1 = entry(engine.eval("source urn:test:volatile | urn:test:upper"));
        assert_eq!(v1.cache.label().as_deref(), Some("2 uncacheable"));
        let v2 = entry(engine.eval("source urn:test:volatile | urn:test:upper"));
        assert_eq!(v2.cache.label().as_deref(), Some("2 uncacheable"));

        // Stable upstream: the whole pipeline caches — computed once, then served
        // (the catalog case).
        let s1 = entry(engine.eval("source urn:test:stable | urn:test:upper"));
        assert_eq!(s1.cache.label().as_deref(), Some("2 computed"));
        let s2 = entry(engine.eval("source urn:test:stable | urn:test:upper"));
        assert_eq!(s2.cache.label().as_deref(), Some("2 cached"));
    }

    #[test]
    fn cache_label_formats_single_and_mixed_outcomes() {
        let mut stats = CacheStats::default();
        assert_eq!(stats.label(), None);
        stats.record(CacheStatus::Hit);
        assert_eq!(stats.label().as_deref(), Some("cached"));
        stats.record(CacheStatus::Miss);
        stats.record(CacheStatus::Uncacheable);
        assert_eq!(
            stats.label().as_deref(),
            Some("1 cached · 1 computed · 1 uncacheable")
        );
    }

    #[test]
    fn sources_an_inline_arg() {
        assert_eq!(
            output(builtin_engine().eval("source urn:test:upper hi")).unwrap(),
            "HI"
        );
    }

    #[test]
    fn pipeline_chains_output_into_the_next_stage() {
        // `wrap` returns "[input]"; piping toUpper into it proves the value flows
        // and is routed to wrap's argument.
        let wrap = FnEndpoint::new("wrap", |inv: &Invocation<'_>| {
            let s = inv.inline_str("in")?;
            Ok(
                Representation::new(ReprType::new("text/plain"), format!("[{s}]").into_bytes())
                    .cacheable(),
            )
        });
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:test:upper"), builtins::to_upper())
            .bind(Exact::new("urn:test:wrap"), wrap);
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ));
        assert_eq!(
            output(engine.eval("source urn:test:upper hi | urn:test:wrap")).unwrap(),
            "[HI]"
        );
    }

    #[test]
    fn pipeline_source_stage_drops_the_keyword() {
        // `A | source <iri>` pipes into `<iri>` exactly as `A | <iri>` does (ledger #3171:
        // the keyword stayed the stage's target, so the bare word `source` was parsed as
        // an IRI → "No scheme found in an absolute IRI").
        let engine = builtin_engine();
        for line in [
            "source urn:demo:echo/hi | source urn:test:upper",
            "source urn:demo:echo/hi | src urn:test:upper",
            "source urn:demo:echo/hi | urn:test:upper",
        ] {
            assert_eq!(output(engine.eval(line)).unwrap(), "HI", "{line}");
        }
    }

    #[test]
    fn quotes_keep_a_pipe_literal_in_the_input() {
        // Without quoting this would split into two stages; the quotes make
        // `a | b` a single literal input to toUpper.
        assert_eq!(
            output(builtin_engine().eval("source urn:test:upper \"a | b\"")).unwrap(),
            "A | B"
        );
    }

    #[test]
    fn quoted_input_preserves_internal_spacing() {
        // Bare words rejoin with single spaces; a quoted word keeps its own.
        assert_eq!(
            output(builtin_engine().eval("source urn:test:upper \"a   b\"")).unwrap(),
            "A   B"
        );
    }

    #[test]
    fn piped_stage_with_a_literal_input_is_an_error() {
        let err = output(builtin_engine().eval("source urn:test:upper hi | urn:test:upper x"))
            .unwrap_err();
        assert!(err.contains("from the pipe"), "got: {err}");
    }

    #[test]
    fn as_conneg_rides_through_a_pipe_without_colliding_with_the_input() {
        // `as=` is the content-negotiation selector, not endpoint input — in a pipe
        // it must ride alongside the piped value, not be mistaken for a literal that
        // collides with it (which used to raise "takes its input from the pipe").
        assert_eq!(
            output(
                builtin_engine().eval("source urn:test:upper hi | urn:test:upper as=text/plain")
            )
            .unwrap(),
            "HI"
        );
    }

    #[test]
    fn a_stray_pipe_is_an_error() {
        let err = output(builtin_engine().eval("source urn:test:upper hi | | urn:test:upper"))
            .unwrap_err();
        assert!(err.contains("empty pipeline stage"), "got: {err}");
    }

    /// Shorthand for an expected unquoted `Word` token.
    fn w(s: &str) -> Token {
        Token::Word(s.into())
    }

    /// Shorthand for an expected `Word` token that was (at least partly) quoted.
    fn q(s: &str) -> Token {
        Token::Word(Word {
            text: s.to_string(),
            quoted: true,
        })
    }

    #[test]
    fn take_named_arg_handles_quotes_and_boundaries() {
        let declared = vec!["title".to_string(), "start".to_string()];
        // a quoted multi-word value is ONE argument, and scanning continues after it
        let (key, value, rest) =
            take_named_arg("title=\"two words\" start=now trailing content", &declared).unwrap();
        assert_eq!((key, value.as_str()), ("title", "two words"));
        let (key, value, rest) = take_named_arg(rest, &declared).unwrap();
        assert_eq!((key, value.as_str()), ("start", "now"));
        assert_eq!(rest, "trailing content");
        assert!(
            take_named_arg(rest, &declared).is_none(),
            "content boundary"
        );
        // escapes inside the quoted value
        let (_, value, _) = take_named_arg("title=\"say \\\"hi\\\"\" x", &declared).unwrap();
        assert_eq!(value, "say \"hi\"");
        // The helper leaves undeclared keys for its caller to handle.
        assert!(take_named_arg("nope=1 x", &declared).is_none());
        // an unterminated quote falls through to content
        assert!(take_named_arg("title=\"oops", &declared).is_none());
    }

    /// The quoting rule is ONE rule: `\"` and `\\` are the only escapes, and any other
    /// backslash is literal. A named sink argument must read a quoted value exactly as the
    /// tokenizer reads it for `source`, or `title="C:\dir"` is `C:\dir` on one verb and
    /// `C:dir` on the other, and a regex like `\d+` silently loses its backslash.
    #[test]
    fn a_named_arg_keeps_an_unknown_escape_literal_like_the_tokenizer() {
        let declared = vec!["title".to_string()];
        for quoted in [r#""C:\dir""#, r#""\d+ \"x\" \\ end""#, r#""a\nb""#] {
            let (_, value, _) = take_named_arg(&format!("title={quoted} rest"), &declared)
                .unwrap_or_else(|| panic!("{quoted} is a terminated quote"));
            assert_eq!(
                vec![q(&value)],
                tokenize(quoted).unwrap(),
                "a sink's named arg and the tokenizer disagree on {quoted}"
            );
        }
        // A backslash that escapes the closing quote, or ends the text, leaves the quote
        // unterminated: the words fall through to content rather than become an argument.
        assert!(take_named_arg(r#"title="abc\" rest"#, &declared).is_none());
        assert!(take_named_arg(r#"title="abc\"#, &declared).is_none());
    }

    #[test]
    fn tokenize_splits_and_unquotes() {
        // The quoted span holds a literal pipe and collapses to one word.
        assert_eq!(
            tokenize("urn:test:upper \"a | b\" | urn:demo:wrap").unwrap(),
            vec![
                w("urn:test:upper"),
                q("a | b"),
                Token::Pipe,
                w("urn:demo:wrap"),
            ]
        );
    }

    #[test]
    fn tokenize_processes_escapes() {
        assert_eq!(
            tokenize(r#"x "say \"hi\" \\ ok""#).unwrap(),
            vec![w("x"), q(r#"say "hi" \ ok"#)]
        );
    }

    #[test]
    fn tokenize_rejects_an_unterminated_quote() {
        assert!(tokenize("x \"unclosed").is_err());
    }

    #[test]
    fn tokenize_recognises_a_standalone_map_operator() {
        assert_eq!(
            tokenize("urn:demo:split a | b .. urn:test:upper").unwrap(),
            vec![
                w("urn:demo:split"),
                w("a"),
                Token::Pipe,
                w("b"),
                Token::Map,
                w("urn:test:upper"),
            ]
        );
    }

    #[test]
    fn tokenize_keeps_dotdot_literal_inside_a_word_or_quotes() {
        // `..` only tokenises as Map when it's a whole, unquoted word.
        assert_eq!(
            tokenize(r#"urn:x/../y ".." z"#).unwrap(),
            vec![w("urn:x/../y"), q(".."), w("z")]
        );
    }

    /// ledger #2508: a word remembers whether any of it was quoted, which is what keeps
    /// `key="<iri>"` text while an unquoted `key=<iri>` is a reference.
    #[test]
    fn tokenize_keeps_whether_a_word_was_quoted() {
        let words: Vec<Option<Result<(String, String), String>>> =
            tokenize(r#"in=<urn:a> in="<urn:a>" "in=<urn:a>" in=<urn:a>x in=<x> <urn:a>"#)
                .unwrap()
                .into_iter()
                .map(|token| match token {
                    Token::Word(word) => word.reference().map(|reference| {
                        reference.map(|(key, iri)| (key.to_string(), iri.as_str().to_string()))
                    }),
                    other => panic!("{other:?}"),
                })
                .collect();
        assert_eq!(
            words[..4],
            [
                Some(Ok(("in".to_string(), "urn:a".to_string()))),
                None,
                None,
                None,
            ]
        );
        assert!(
            matches!(&words[4], Some(Err(e)) if e.contains(r#"`in="<x>"`"#)),
            "{words:?}"
        );
        assert_eq!(words[5], None, "a positional `<iri>` is text");
    }

    #[test]
    fn tokenize_splits_fork_punctuation_even_without_spaces() {
        // `(`, `)`, `;` split mid-word like `|`, so spacing inside a fork is optional.
        assert_eq!(
            tokenize("(a|b;c)").unwrap(),
            vec![
                Token::Open,
                w("a"),
                Token::Pipe,
                w("b"),
                Token::Semi,
                w("c"),
                Token::Close,
            ]
        );
    }

    #[test]
    fn parse_spec_builds_a_nested_fork() {
        // `a | ( b ; c .. d )` — a fork whose second branch is itself a map pipeline.
        let pipeline = parse_spec("a | ( b ; c .. d )").unwrap();
        assert_eq!(
            pipeline,
            Pipeline {
                first: Node::Source(vec!["a".into()]),
                rest: vec![Step {
                    connector: Connector::Pipe,
                    node: Node::Fork(vec![
                        Pipeline {
                            first: Node::Source(vec!["b".into()]),
                            rest: vec![],
                        },
                        Pipeline {
                            first: Node::Source(vec!["c".into()]),
                            rest: vec![Step {
                                connector: Connector::Map,
                                node: Node::Source(vec!["d".into()]),
                            }],
                        },
                    ]),
                }],
            }
        );
    }

    #[test]
    fn parse_spec_strips_a_source_keyword_from_a_later_stage() {
        // `a | source urn:x k=v` parses as `a | urn:x k=v` (ledger #3171).
        let bare = parse_spec("urn:a | urn:x k=v").unwrap();
        assert_eq!(parse_spec("urn:a | source urn:x k=v").unwrap(), bare);
        assert_eq!(parse_spec("urn:a | src urn:x k=v").unwrap(), bare);
    }

    #[test]
    fn parse_spec_reads_a_trailing_sink_as_a_sink_node() {
        // `source a | sink urn:x k=v` — the `sink`-led stage parses to a Sink node
        // carrying the target IRI and its args (the keyword is stripped), not a
        // Source of the bare word `sink`.
        assert_eq!(
            parse_spec("urn:a | sink urn:x k=v").unwrap(),
            Pipeline {
                first: Node::Source(vec!["urn:a".into()]),
                rest: vec![Step {
                    connector: Connector::Pipe,
                    node: Node::Sink(vec!["urn:x".into(), "k=v".into()]),
                }],
            }
        );
    }

    #[test]
    fn parse_spec_rejects_malformed_forks() {
        assert!(parse_spec("( a ; b").unwrap_err().contains("unclosed"));
        assert!(parse_spec("a )").unwrap_err().contains("unmatched `)`"));
        assert!(parse_spec("a ; b").unwrap_err().contains("outside"));
        assert!(parse_spec("( )").unwrap_err().contains("empty"));
        assert!(parse_spec("( a ; )").unwrap_err().contains("stray `;`"));
    }

    /// ledger #1166: single quotes are not engine quotes, so an operator inside `'…'`
    /// still splits. The grammar is unchanged (an apostrophe is ordinary text); the
    /// refusal names the quote the engine DOES honor, and only when a `'` is present.
    #[test]
    fn a_single_quoted_operator_is_refused_with_the_quote_that_works() {
        let err = parse_spec("urn:q query='SELECT ?s ; x'").unwrap_err();
        assert!(err.contains("outside") && err.contains("`\"…\"`"), "{err}");
        let err = parse_spec("urn:q query='a) b'").unwrap_err();
        assert!(
            err.contains("unmatched") && err.contains("not `'…'`"),
            "{err}"
        );
        assert!(!parse_spec("a ; b").unwrap_err().contains("quotes with"));
        // …and the double-quoted form it points at parses, operator intact.
        let pipeline = parse_spec(r#"urn:q query="SELECT ?s ; x""#).expect("quoted");
        assert_eq!(
            pipeline.first,
            Node::Source(vec![
                "urn:q".into(),
                Word {
                    text: "query=SELECT ?s ; x".to_string(),
                    quoted: true,
                },
            ])
        );
        // An apostrophe in a positional value is still ordinary text.
        assert_eq!(
            parse_spec("urn:fn:echo don't").expect("plain").first,
            Node::Source(vec!["urn:fn:echo".into(), "don't".into()])
        );
    }

    /// An engine over the list-y builtins: `reverseList` (newline list in/out)
    /// and `toUpper`, for exercising `..` map.
    fn list_engine() -> Engine {
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:test:reverse"), builtins::reverse_list())
            .bind(Exact::new("urn:test:upper"), builtins::to_upper());
        Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ))
    }

    /// An engine with a two-argument `greet` endpoint (`greeting` + `name`),
    /// plus `toUpper`/`reverseList`, for exercising `name=value` routing.
    fn greet_engine() -> Engine {
        let greet = FnEndpoint::new("greet", |inv: &Invocation<'_>| {
            let greeting = inv.inline_str("greeting")?;
            let name = inv.inline_str("name")?;
            Ok(Representation::new(
                ReprType::new("text/plain"),
                format!("{greeting}, {name}").into_bytes(),
            )
            .cacheable())
        })
        .with_description(
            Description::new("greet")
                .verb(Verb::Source)
                .verb(Verb::Meta)
                .input(ArgSpec::new("greeting"))
                .input(ArgSpec::new("name"))
                .output("text/plain"),
        );
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:demo:greet"), greet)
            .bind(Exact::new("urn:test:upper"), builtins::to_upper())
            .bind(Exact::new("urn:test:reverse"), builtins::reverse_list());
        Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ))
    }

    #[test]
    fn names_both_arguments() {
        assert_eq!(
            output(greet_engine().eval("source urn:demo:greet greeting=Hello name=World")).unwrap(),
            "Hello, World"
        );
    }

    #[test]
    fn named_arguments_are_order_independent() {
        assert_eq!(
            output(greet_engine().eval("source urn:demo:greet name=World greeting=Hi")).unwrap(),
            "Hi, World"
        );
    }

    const GIVEN_TWICE: &str = "given twice; an argument takes one value, so name it once";

    /// ledger #387: `greeting=Hi greeting=Yo` used to reach the endpoint as `greeting=Yo`,
    /// silently. Every place the text face assembles named arguments refuses the repeat,
    /// naming the argument, in the typed `InvalidArgument` form — a first stage, a piped
    /// stage, a map, the reserved `as`, and the `cache` probe and `plan` that share the
    /// stage grammar.
    #[test]
    fn a_named_argument_given_twice_is_refused_at_every_source_stage() {
        let engine = greet_engine();
        let refusal = format!("invalid argument `greeting`: {GIVEN_TWICE}");
        for line in [
            "source urn:demo:greet greeting=Hi greeting=Yo name=World",
            "source urn:demo:greet greeting=Hi name=World greeting=Hi",
            "source urn:test:upper world | urn:demo:greet greeting=Hi greeting=Yo",
            "source urn:test:reverse \"a\nb\" .. urn:demo:greet greeting=Hi greeting=Yo",
            "cache urn:demo:greet greeting=Hi greeting=Yo name=World",
            "plan urn:demo:greet greeting=Hi greeting=Yo name=World",
        ] {
            assert_eq!(output(engine.eval(line)).unwrap_err(), refusal, "{line}");
        }
        assert_eq!(
            output(
                engine.eval(
                    "source urn:demo:greet greeting=Hi name=World as=text/plain as=text/turtle"
                )
            )
            .unwrap_err(),
            format!("invalid argument `as`: {GIVEN_TWICE}")
        );
        // Two DIFFERENT names are still fine. An undeclared key, repeated or not, is refused
        // as undeclared (ledger #2502), before the given-twice rule could see it.
        assert_eq!(
            output(engine.eval("source urn:demo:greet greeting=Hi name=World")).unwrap(),
            "Hi, World"
        );
        assert!(output(engine.eval("source urn:test:upper a=b a=c"))
            .unwrap_err()
            .contains("declares no argument `a`"));
    }

    /// ledger #387, the write verbs: the top-level `sink`/`delete` and a piped `sink` stage
    /// (and its `plan`) refuse a repeated named argument rather than keep the last.
    #[test]
    fn a_named_argument_given_twice_is_refused_by_the_write_verbs() {
        let refusal = format!("invalid argument `url`: {GIVEN_TWICE}");
        let engine = write_engine();
        for line in [
            "sink urn:test:write url=https://a/ url=https://b/ the body",
            "delete urn:test:write url=https://a/ url=https://b/",
        ] {
            assert_eq!(output(engine.eval(line)).unwrap_err(), refusal, "{line}");
        }
        assert_eq!(
            output(engine.eval("sink urn:test:write content=one content=two")).unwrap_err(),
            format!("invalid argument `content`: {GIVEN_TWICE}")
        );
        let engine = pipe_sink_engine();
        for line in [
            "source urn:test:upper hi | sink urn:test:write url=https://a/ url=https://b/",
            "plan urn:test:upper hi | sink urn:test:write url=https://a/ url=https://b/",
        ] {
            assert_eq!(output(engine.eval(line)).unwrap_err(), refusal, "{line}");
        }
        assert_eq!(
            output(engine.eval("source urn:test:upper hi | sink urn:test:write as=a as=b"))
                .unwrap_err(),
            format!("invalid argument `as`: {GIVEN_TWICE}")
        );
    }

    #[test]
    fn positional_fills_the_one_unnamed_argument() {
        // `name` is named; the positional `Hello` lands in the remaining `greeting`.
        assert_eq!(
            output(greet_engine().eval("source urn:demo:greet Hello name=World")).unwrap(),
            "Hello, World"
        );
    }

    #[test]
    fn an_unreachable_mount_names_the_connection_failure_for_a_named_argument() {
        struct UnreachablePeer;
        impl Resolver for UnreachablePeer {
            fn issue(
                &self,
                _: Request,
            ) -> Result<(Representation, ikigai_resolve::CacheStatus), ikigai_core::Error>
            {
                Err(ikigai_core::Error::Unavailable(
                    "dial test://peer: connection refused".into(),
                ))
            }

            fn is_cached(&self, _: &Request, _: &Capability) -> bool {
                false
            }

            fn entries(&self) -> Option<Vec<ikigai_core::SpaceEntry>> {
                None
            }
        }

        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(ikigai_resolve::MountedRemote::new(
                Arc::new(UnreachablePeer),
                "urn:hub:",
                "test://peer",
            )),
            Arc::new(JsonRenderer),
        ));

        let error = output(engine.eval("source urn:hub:iki:fn:toUpper in=hello")).unwrap_err();
        assert_eq!(error, "unavailable: dial test://peer: connection refused");
        let notes = engine.last_contract_notes();
        assert_eq!(notes.len(), 1, "{notes:?}");
        assert_eq!(notes[0].target, "urn:hub:iki:fn:toUpper");
        assert_eq!(notes[0].reason, error);
        assert!(notes[0].to_string().starts_with(
            "contract unavailable for urn:hub:iki:fn:toUpper: unavailable: dial test://peer: connection refused"
        ));
    }

    /// ledger #98: a contract fetch that FAILS is no longer silent. On a kernel with no Meta
    /// renderer the value still routes to `in` exactly as before (kept: such a kernel still
    /// works), and the line now carries a note naming the target and why. A contract that is
    /// read, or a target that does not resolve (absent, not unavailable), notes nothing.
    #[test]
    fn an_unavailable_contract_is_noted_and_routing_is_unchanged() {
        let echo_in = FnEndpoint::new("echo-in", |inv: &Invocation<'_>| {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                inv.inline_str("in").unwrap_or("-").as_bytes().to_vec(),
            ))
        });
        let space = EndpointSpace::new().bind(Exact::new("urn:test:echo-in"), echo_in);
        // No Meta renderer: the contract cannot be read.
        let engine = Engine::new(Kernel::new(Arc::new(space)));
        assert_eq!(
            output(engine.eval("source urn:test:echo-in hello")).unwrap(),
            "hello",
            "the value still routes to `in`"
        );
        let notes = engine.last_contract_notes();
        assert_eq!(notes.len(), 1, "{notes:?}");
        assert_eq!(notes[0].target, "urn:test:echo-in");
        assert!(notes[0].reason.contains("Meta renderer"), "{notes:?}");
        let shown = notes[0].to_string();
        assert!(
            shown.starts_with("contract unavailable for urn:test:echo-in")
                && shown.contains("`in`"),
            "{shown}"
        );

        assert_eq!(
            output(engine.eval("source urn:test:echo-in hello | urn:test:echo-in")).unwrap(),
            "hello"
        );
        assert_eq!(engine.last_contract_notes(), notes);

        // The notes describe ONE line: the next line starts clean.
        engine.eval("cap");
        assert!(engine.last_contract_notes().is_empty());

        // Absent is not unavailable: an unresolved target notes nothing (its request errs).
        assert!(output(engine.eval("source urn:test:nothing hello")).is_err());
        assert!(engine.last_contract_notes().is_empty());

        // A contract that is read notes nothing.
        let greet = greet_engine();
        output(greet.eval("source urn:test:upper world | urn:demo:greet greeting=Hi")).unwrap();
        assert!(greet.last_contract_notes().is_empty());
    }

    #[test]
    fn an_empty_quoted_source_argument_is_a_value() {
        let engine = greet_engine();
        assert_eq!(
            output(engine.eval(r#"source urn:demo:greet greeting=Hi name="""#)).unwrap(),
            "Hi, "
        );
        engine.set_piped_input(b"stdin".to_vec());
        assert_eq!(
            output(engine.eval(r#"source urn:demo:greet greeting=Hi """#)).unwrap(),
            "Hi, "
        );
        assert_eq!(
            output(engine.eval("source urn:demo:greet greeting=Hi")).unwrap(),
            "Hi, stdin"
        );
    }

    #[test]
    fn an_empty_quoted_source_argument_conflicts_with_a_pipe() {
        let err = output(
            greet_engine().eval(r#"source urn:test:upper world | urn:demo:greet greeting=Hi """#),
        )
        .unwrap_err();
        assert!(err.contains("drop the literal input"), "{err}");
    }

    #[test]
    fn a_plan_records_an_empty_quoted_source_argument() {
        let engine = greet_engine();
        let positional = output(engine.eval(r#"plan urn:demo:greet greeting=Hi """#)).unwrap();
        assert!(
            positional.contains("ik:inputName \"name\" ;\n    ik:value \"\" ."),
            "{positional}"
        );
    }

    #[test]
    fn a_pipe_fills_the_one_unnamed_argument() {
        // `greeting` is named; the piped value lands in the remaining `name`.
        assert_eq!(
            output(greet_engine().eval("source urn:test:upper world | urn:demo:greet greeting=Hi"))
                .unwrap(),
            "Hi, WORLD"
        );
    }

    #[test]
    fn map_threads_items_through_a_fixed_named_argument() {
        // `greeting` is pinned; `..` feeds each list item into the remaining `name`.
        let out = output(
            greet_engine().eval("source urn:test:reverse \"a\nb\" .. urn:demo:greet greeting=Hi"),
        )
        .unwrap();
        assert_eq!(out, "Hi, b\nHi, a");
    }

    /// ledger #2502: a word that NAMES an argument the contract does not declare is a typo,
    /// and is refused. It used to be sent as positional text, so `toUpper inn=abc` answered
    /// `INN=ABC` and `greet greting=Hello name=Joe` answered `greting=Hello, Joe`.
    #[test]
    fn an_undeclared_argument_name_is_refused() {
        let engine = greet_engine();
        let err = output(engine.eval("source urn:test:upper inn=abc")).unwrap_err();
        assert_eq!(
            err,
            "`urn:test:upper` declares no argument `inn` (its arguments: `in`). To send \
             `inn=abc` as text, name the argument it fills: in=\"inn=abc\""
        );
        let err = output(engine.eval("source urn:demo:greet greting=Hello name=Joe")).unwrap_err();
        assert!(
            err.starts_with("`urn:demo:greet` declares no argument `greting` (its arguments: ")
                && err.contains("`greeting`")
                && err.contains("`name`")
                && err.ends_with("<argument>=\"greting=Hello\""),
            "{err}"
        );
        // The same word in a later pipe stage is refused the same way.
        assert!(
            output(engine.eval("source urn:test:upper a | urn:test:upper inn=x"))
                .unwrap_err()
                .contains("declares no argument `inn`")
        );
    }

    /// The way out the refusal names: text holding `=` goes to an argument by name. Text whose
    /// part before `=` is not an argument name (`2+2=4`, a quoted `"x y=z"`) is still text.
    #[test]
    fn text_holding_equals_is_sent_by_naming_its_argument() {
        let engine = greet_engine();
        assert_eq!(
            output(engine.eval("source urn:test:upper in=\"a=b\"")).unwrap(),
            "A=B"
        );
        assert_eq!(
            output(engine.eval("source urn:test:upper 2+2=4")).unwrap(),
            "2+2=4"
        );
        assert_eq!(
            output(engine.eval("source urn:test:upper \"x y=z\"")).unwrap(),
            "X Y=Z"
        );
    }

    /// Without a contract the engine cannot tell a typo from text, so routing still fails
    /// open (ledger #98): an undeclared `key=value` stays positional, and the line is noted.
    #[test]
    fn without_a_contract_an_undeclared_key_stays_text() {
        let echo_in = FnEndpoint::new("echo-in", |inv: &Invocation<'_>| {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                inv.inline_str("in").unwrap_or("-").as_bytes().to_vec(),
            ))
        });
        let space = EndpointSpace::new().bind(Exact::new("urn:test:echo-in"), echo_in);
        let engine = Engine::new(Kernel::new(Arc::new(space)));
        assert_eq!(
            output(engine.eval("source urn:test:echo-in inn=abc")).unwrap(),
            "inn=abc"
        );
        assert_eq!(engine.last_contract_notes().len(), 1);
    }

    #[test]
    fn a_positional_value_with_two_unnamed_arguments_is_ambiguous() {
        let err = output(greet_engine().eval("source urn:demo:greet Hello")).unwrap_err();
        assert!(err.contains("name one with `key=value`"), "got: {err}");
    }

    #[test]
    fn a_value_fills_the_sole_required_arg_when_others_are_optional() {
        // `content` (required) + `base` (optional): a positional/piped value fills `content`,
        // leaving the optional `base` unset — not ambiguous (the json-ld ops rely on this).
        let opt = FnEndpoint::new("opt", |inv: &Invocation<'_>| {
            let content = inv.inline_str("content")?;
            Ok(Representation::new(
                ReprType::new("text/plain"),
                content.to_uppercase().into_bytes(),
            )
            .cacheable())
        })
        .with_description(
            Description::new("opt")
                .verb(Verb::Source)
                .verb(Verb::Meta)
                .input(ArgSpec::new("content"))
                .input(ArgSpec::new("base").optional())
                .output("text/plain"),
        );
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(EndpointSpace::new().bind(Exact::new("urn:demo:opt"), opt)),
            Arc::new(JsonRenderer),
        ));
        assert_eq!(
            output(engine.eval("source urn:demo:opt hello")).unwrap(),
            "HELLO"
        );
    }

    /// An engine over the ArgSpec shapes of core 0.1.105 (ledger #1547): an input GROUP
    /// with a pipe member (`lift`: exactly one of `content` or `in`, a pipe filling
    /// `content`), a LIST argument (`graphs`: `graph` comma-or-whitespace separated, beside
    /// a plain `query`), an OPEN argument set (`compose`: `src` plus any name), and a
    /// cacheable counter whose thread a piped `sink urn:kernel:cut` can cut.
    fn shape_engine() -> Engine {
        use ikigai_core::{InputGroup, ListSeparator};
        let lift = FnEndpoint::new("lift", |inv: &Invocation<'_>| {
            let text = match (inv.inline_str("content"), inv.inline_str("in")) {
                (Ok(content), Err(_)) => format!("content={content}"),
                (Err(_), Ok(by_name)) => format!("in={by_name}"),
                (Ok(_), Ok(_)) => "both".to_string(),
                (Err(_), Err(_)) => "neither".to_string(),
            };
            Ok(Representation::new(
                ReprType::new("text/plain"),
                text.into_bytes(),
            ))
        })
        .with_description(
            Description::new("lift")
                .verb(Verb::Source)
                .verb(Verb::Meta)
                .input(ArgSpec::new("content").optional())
                .input(ArgSpec::new("in").optional())
                .group(InputGroup::exactly_one(["content", "in"]).pipe("content"))
                .output("text/plain"),
        );
        let graphs = FnEndpoint::new("graphs", |inv: &Invocation<'_>| {
            let text = format!(
                "graph={} query={}",
                inv.inline_str("graph").unwrap_or("-"),
                inv.inline_str("query").unwrap_or("-")
            );
            Ok(Representation::new(
                ReprType::new("text/plain"),
                text.into_bytes(),
            ))
        })
        .with_description(
            Description::new("graphs")
                .verb(Verb::Source)
                .verb(Verb::Sink)
                .verb(Verb::Meta)
                .input(
                    ArgSpec::new("graph")
                        .optional()
                        .list(ListSeparator::CommaOrWhitespace),
                )
                .input(ArgSpec::new("query").optional())
                .input(ArgSpec::new("content").optional())
                .output("text/plain"),
        );
        let compose = FnEndpoint::new("compose", |inv: &Invocation<'_>| {
            let text = format!(
                "src={} title={}",
                inv.inline_str("src").unwrap_or("-"),
                inv.inline_str("title").unwrap_or("-")
            );
            Ok(Representation::new(
                ReprType::new("text/plain"),
                text.into_bytes(),
            ))
        })
        .with_description(
            Description::new("compose")
                .verb(Verb::Source)
                .verb(Verb::Sink)
                .verb(Verb::Meta)
                .input(ArgSpec::new("src"))
                .input(ArgSpec::new("content").optional())
                .open_arguments("each fills a {name} marker in the body")
                .output("text/plain"),
        );
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = FnEndpoint::new("counter", move |_: &Invocation<'_>| {
            let n = reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            Ok(
                Representation::new(ReprType::new("text/plain"), n.to_string().into_bytes())
                    .cacheable(),
            )
        });
        let thread_name = FnEndpoint::new("thread-name", |_: &Invocation<'_>| {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                b"urn:demo:counter".to_vec(),
            ))
        });
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:demo:lift"), lift)
            .bind(Exact::new("urn:demo:graphs"), graphs)
            .bind(Exact::new("urn:demo:compose"), compose)
            .bind(Exact::new("urn:demo:counter"), counter)
            .bind(Exact::new("urn:demo:thread-name"), thread_name)
            .bind(Exact::new("urn:test:upper"), builtins::to_upper());
        Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ))
    }

    /// ledger #1547: a group member is declared OPTIONAL, so before the engine read groups a
    /// piped or positional value reaching `exactly_one(["content", "in"]).pipe("content")`
    /// found no required input and was refused as ambiguous: every endpoint that moved its
    /// intake into a group left every pipeline. The pipe member now counts as required
    /// while no member of its group is named; naming `in=` satisfies the group and leaves
    /// no slot, so a value after it is refused as "already set", never routed into the
    /// other member and then refused as "got both".
    #[test]
    fn a_value_fills_a_groups_pipe_member() {
        let engine = shape_engine();
        assert_eq!(
            output(engine.eval("source urn:test:upper hi | urn:demo:lift")).unwrap(),
            "content=HI",
            "a pipe fills the group's pipe member"
        );
        assert_eq!(
            output(engine.eval("source urn:demo:lift hello")).unwrap(),
            "content=hello",
            "so does a positional value"
        );
        assert_eq!(
            output(engine.eval("source urn:test:upper \"a\nb\" .. urn:demo:lift")).unwrap(),
            "content=A\ncontent=B",
            "and each mapped item"
        );
        assert_eq!(
            output(engine.eval("source urn:demo:lift in=urn:x")).unwrap(),
            "in=urn:x",
            "the other member still works by name, with no value"
        );
        let err =
            output(engine.eval("source urn:test:upper hi | urn:demo:lift in=urn:x")).unwrap_err();
        assert!(err.contains("no argument left"), "got: {err}");
        // A batch's stdin reads the same rule: the pipe member is a slot it may fill.
        engine.set_piped_input(b"from stdin".to_vec());
        assert_eq!(
            output(engine.eval("source urn:demo:lift")).unwrap(),
            "content=from stdin"
        );
        // ...and not once the group is satisfied by name (stdin is left unread).
        engine.set_piped_input(b"unread".to_vec());
        assert_eq!(
            output(engine.eval("source urn:demo:lift in=urn:y")).unwrap(),
            "in=urn:y"
        );
        // The plan records the same routing for a positional value.
        let plan = output(engine.eval("plan urn:demo:lift hello")).unwrap();
        assert!(plan.contains("ik:inputName \"content\""), "{plan}");
    }

    /// ledger #1547's lead case: `urn:kernel:cut` declares `exactly_one(["thread",
    /// "content"]).pipe("content")`, so `… | sink urn:kernel:cut` takes the THREAD from the
    /// pipe (a sink's piped value is its `content`) and cuts it; naming `thread=` beside a
    /// pipe is the group broken, and is refused rather than cut either one.
    #[test]
    fn a_piped_value_is_the_thread_kernel_cut_cuts() {
        let engine = shape_engine();
        assert_eq!(output(engine.eval("source urn:demo:counter")).unwrap(), "1");
        assert_eq!(
            output(engine.eval("source urn:demo:counter")).unwrap(),
            "1",
            "cached"
        );
        assert_eq!(
            output(engine.eval("source urn:demo:thread-name | sink urn:kernel:cut")).unwrap(),
            "cut urn:demo:counter\n"
        );
        assert_eq!(
            output(engine.eval("source urn:demo:counter")).unwrap(),
            "2",
            "the cut thread recomputes"
        );
        let err = output(
            engine.eval("source urn:demo:thread-name | sink urn:kernel:cut thread=urn:demo:x"),
        )
        .unwrap_err();
        assert!(err.contains("got both"), "got: {err}");
    }

    /// ledger #1547 (with #387, #1731): a LIST argument is the one repeatable argument. Its
    /// repeats are joined with the separator's canonical character before the request is
    /// built, so `graph=A graph=B` and `graph=A,B` are one request at every place the text
    /// face assembles named arguments; a repeat of a non-list argument is still refused.
    #[test]
    fn a_list_argument_given_twice_joins() {
        let engine = shape_engine();
        for line in [
            "source urn:demo:graphs graph=urn:a graph=urn:b",
            "source urn:demo:graphs graph=urn:a,urn:b",
            "source urn:test:upper hi | urn:demo:graphs graph=urn:a query=q graph=urn:b",
        ] {
            let got = output(engine.eval(line)).unwrap();
            assert!(got.starts_with("graph=urn:a,urn:b "), "{line}: {got}");
        }
        // The write verbs: the top-level `sink` and a piped `sink` stage.
        assert_eq!(
            output(engine.eval("sink urn:demo:graphs graph=urn:a graph=urn:b body")).unwrap(),
            "graph=urn:a,urn:b query=-"
        );
        assert_eq!(
            output(
                engine.eval(
                    "source urn:test:upper hi | sink urn:demo:graphs graph=urn:a graph=urn:b"
                )
            )
            .unwrap(),
            "graph=urn:a,urn:b query=-"
        );
        // A plan records the joined value, once.
        let plan = output(engine.eval("plan urn:demo:graphs graph=urn:a graph=urn:b")).unwrap();
        assert!(plan.contains("urn:a,urn:b"), "{plan}");
        // A non-list name given twice is still refused, in the shared display form.
        assert_eq!(
            output(engine.eval("source urn:demo:graphs query=a query=b")).unwrap_err(),
            format!("invalid argument `query`: {GIVEN_TWICE}")
        );
        assert_eq!(
            output(engine.eval("sink urn:demo:graphs query=a query=b body")).unwrap_err(),
            format!("invalid argument `query`: {GIVEN_TWICE}")
        );
    }

    /// ledger #1547 (#607): on an OPEN argument set every `key=value` word is a named
    /// argument, so `compose src=urn:x title=y` passes `title` instead of taking `title=y`
    /// for a positional value with nowhere to go.
    #[test]
    fn an_open_action_takes_unknown_names() {
        let engine = shape_engine();
        assert_eq!(
            output(engine.eval("source urn:demo:compose src=urn:x title=Hello")).unwrap(),
            "src=urn:x title=Hello"
        );
        assert_eq!(
            output(engine.eval("source urn:test:upper urn:x | urn:demo:compose title=Hi")).unwrap(),
            "src=URN:X title=Hi",
            "the pipe still fills the one required declared input"
        );
        assert_eq!(
            output(engine.eval("sink urn:demo:compose src=urn:x title=Hi the body")).unwrap(),
            "src=urn:x title=Hi"
        );
        assert_eq!(
            output(
                engine.eval("source urn:test:upper b | sink urn:demo:compose src=urn:x title=Hi")
            )
            .unwrap(),
            "src=urn:x title=Hi"
        );
        // An unknown name is still checked for the given-twice rule.
        assert_eq!(
            output(engine.eval("source urn:demo:compose src=urn:x title=a title=b")).unwrap_err(),
            format!("invalid argument `title`: {GIVEN_TWICE}")
        );
        // On a CLOSED action an undeclared `k=v` is refused (ledger #2502); it used to be
        // positional text.
        assert!(
            output(greet_engine().eval("source urn:demo:greet bogus=x name=World"))
                .unwrap_err()
                .contains("declares no argument `bogus`")
        );
    }

    #[test]
    fn an_extra_value_when_all_arguments_are_named_errors() {
        let err = output(greet_engine().eval("source urn:demo:greet greeting=Hi name=W extra"))
            .unwrap_err();
        assert!(err.contains("no argument left"), "got: {err}");
    }

    #[test]
    fn map_applies_the_next_stage_per_item() {
        // reverseList flips the three lines; `..` then uppercases each independently.
        let out =
            output(list_engine().eval("source urn:test:reverse \"a\nb\nc\" .. urn:test:upper"))
                .unwrap();
        assert_eq!(out, "C\nB\nA");
    }

    #[test]
    fn map_ignores_a_terminating_newline() {
        for spawner in [false, true] {
            for stage in ["urn:test:upper", "( urn:test:upper | urn:test:upper )"] {
                for (input, expected, width) in [
                    ("a\nb\n", "A\nB", 2),
                    ("a\n\nb\n", "A\n\nB", 3),
                    ("a\nb\n\n", "A\nB\n", 3),
                    ("a\nb", "A\nB", 2),
                    ("\n", "", 1),
                    ("", "", 0),
                ] {
                    let mut engine = list_engine();
                    if spawner {
                        engine = engine.with_spawner(Arc::new(InlineSpawner));
                    }
                    let line = format!("source urn:test:upper in=\"{input}\" .. {stage}");
                    assert_eq!(output(engine.eval(&line)).unwrap(), expected, "{line:?}");
                    assert_eq!(engine.last_fan_out().unwrap().nominal, width, "{line:?}");
                }
            }
        }
    }

    #[test]
    fn map_and_pipe_compose() {
        // Whole-value pipe into reverseList, then map toUpper over its items.
        let out = output(
            list_engine()
                .eval("source urn:test:upper \"x\ny\" | urn:test:reverse .. urn:test:upper"),
        )
        .unwrap();
        assert_eq!(out, "Y\nX");
    }

    #[test]
    fn map_passes_blank_items_through_as_empty_input() {
        // A blank line in the list (here the reversed middle of `a\n\nb`) must
        // reach the stage as an empty input, not be dropped into a no-argument
        // request that errors with "missing required argument".
        let out = output(list_engine().eval("source urn:test:upper \"a\n\nb\" .. urn:test:upper"))
            .unwrap();
        assert_eq!(out, "A\n\nB");
    }

    #[test]
    fn map_propagates_a_stage_error() {
        let out = output(list_engine().eval("source urn:test:upper \"a\nb\" .. urn:test:nope"));
        assert!(out.is_err());
    }

    #[test]
    fn map_stage_with_a_literal_input_is_an_error() {
        let err =
            output(list_engine().eval("source urn:test:upper hi .. urn:test:upper x")).unwrap_err();
        assert!(err.contains("from the pipe"), "got: {err}");
    }

    #[test]
    fn fork_fans_the_input_to_each_branch_and_joins() {
        // `X\nY` reaches both branches: reverseList flips it, toUpper passes it
        // through; outputs join with a newline.
        let out = output(
            list_engine()
                .eval("source urn:test:upper \"x\ny\" | ( urn:test:reverse ; urn:test:upper )"),
        )
        .unwrap();
        assert_eq!(out, "Y\nX\nX\nY");
    }

    #[test]
    fn fork_branches_can_be_multi_stage_pipelines() {
        // First branch is a two-stage pipeline; second is a single stage.
        let out = output(list_engine().eval(
            "source urn:test:reverse \"x\ny\nz\" | ( urn:test:upper | urn:test:reverse ; urn:test:upper )",
        ))
        .unwrap();
        assert_eq!(out, "X\nY\nZ\nZ\nY\nX");
    }

    #[test]
    fn fork_at_the_top_level_runs_each_branch_with_its_own_literal() {
        // No incoming value, so each branch's first stage takes its own literal.
        let out =
            output(list_engine().eval("source ( urn:test:upper a ; urn:test:upper b )")).unwrap();
        assert_eq!(out, "A\nB");
    }

    #[test]
    fn map_into_a_fork_fans_each_item() {
        // reverseList → `b\na`; `..` runs the fork per item, each fanned to both.
        let out = output(
            list_engine()
                .eval("source urn:test:reverse \"a\nb\" .. ( urn:test:upper ; urn:test:upper )"),
        )
        .unwrap();
        assert_eq!(out, "B\nB\nA\nA");
    }

    #[test]
    fn fork_propagates_a_branch_error() {
        let out = list_engine()
            .eval("source urn:test:upper \"a\nb\" | ( urn:test:upper ; urn:test:nope )");
        assert!(output(out).is_err());
    }

    #[test]
    fn piped_fork_branch_with_a_literal_input_is_an_error() {
        let err = output(
            list_engine().eval("source urn:test:upper hi | ( urn:test:upper x ; urn:test:upper )"),
        )
        .unwrap_err();
        assert!(err.contains("from the pipe"), "got: {err}");
    }

    #[test]
    fn pipeline_propagates_a_stage_error() {
        assert!(output(builtin_engine().eval("source urn:test:upper hi | urn:test:nope")).is_err());
    }

    #[test]
    fn pipeline_into_binding_only_endpoint_errors() {
        let err = output(builtin_engine().eval("source urn:test:upper hi | urn:demo:echo/x"))
            .unwrap_err();
        assert!(err.contains("identifier"), "got: {err}");
    }

    #[test]
    fn lists_the_bound_resources() {
        let listing = output(builtin_engine().eval("list")).unwrap();
        assert!(listing.contains("urn:test:upper"));
        assert!(listing.contains("to-upper"));
        assert!(listing.contains("urn:demo:echo/{message}"));
        assert!(listing.contains("echo"));
    }

    #[test]
    fn list_on_a_non_enumerable_space_errors() {
        let inner = Arc::new(EndpointSpace::new().bind(Exact::new("urn:x"), builtins::to_upper()));
        let engine = Engine::new(Kernel::new(Arc::new(Rewrite::new(inner, |_iri| None))));
        assert!(output(engine.eval("list")).is_err());
    }

    #[test]
    fn resolves_a_template_binding() {
        assert_eq!(
            output(builtin_engine().eval("source urn:demo:echo/hello")).unwrap(),
            "hello"
        );
    }

    #[test]
    fn passing_a_value_to_a_binding_endpoint_is_a_helpful_error() {
        let err = output(builtin_engine().eval("source urn:demo:echo/hi extra")).unwrap_err();
        assert!(err.contains("identifier"), "got: {err}");
    }

    #[test]
    fn routes_input_to_the_declared_argument_name() {
        // `shout` reads a `text` argument, not `in`. Contract-driven routing must
        // send the input there; a hardcoded `in` would make this fail.
        let shout = FnEndpoint::new("shout", |inv: &Invocation<'_>| {
            let text = inv.inline_str("text")?;
            Ok(Representation::new(
                ReprType::new("text/plain"),
                text.to_uppercase().into_bytes(),
            )
            .cacheable())
        })
        .with_description(
            Description::new("shout")
                .verb(Verb::Source)
                .verb(Verb::Meta)
                .input(ArgSpec::new("text").summary("the text to shout"))
                .output("text/plain"),
        );
        let space = EndpointSpace::new().bind(Exact::new("urn:test:shout"), shout);
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ));
        assert_eq!(
            output(engine.eval("source urn:test:shout hi")).unwrap(),
            "HI"
        );
    }

    #[test]
    fn unknown_command_is_an_error() {
        assert!(output(builtin_engine().eval("frobnicate x")).is_err());
    }

    #[test]
    fn unresolved_iri_is_an_error() {
        assert!(output(builtin_engine().eval("source urn:test:nope x")).is_err());
    }

    #[test]
    fn control_words_map_to_actions() {
        assert!(matches!(builtin_engine().eval("quit"), Action::Quit));
        assert!(matches!(builtin_engine().eval("help"), Action::Help));
        assert!(matches!(builtin_engine().eval("clear"), Action::Clear));
        assert!(matches!(builtin_engine().eval("cls"), Action::Clear));
        assert!(matches!(builtin_engine().eval("   "), Action::Noop));
    }

    #[test]
    fn declared_arguments_lists_only_by_value_inputs() {
        // Only `Argument`-source inputs, in declaration order — bindings excluded.
        let description = Description::new("x")
            .input(ArgSpec::new("greeting"))
            .input(ArgSpec::new("who").binding())
            .input(ArgSpec::new("name"));
        assert_eq!(
            declared_arguments(Some(&description)),
            vec!["greeting", "name"]
        );

        // A binding-only contract and an absent contract both yield no arguments.
        let binding = Description::new("echo").input(ArgSpec::new("message").binding());
        assert!(declared_arguments(Some(&binding)).is_empty());
        assert!(declared_arguments(None).is_empty());
    }

    #[test]
    fn a_source_with_no_inputs_refuses_piped_and_positional_values() {
        let fixed = FnEndpoint::new("fixed", |_: &Invocation<'_>| {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                b"fixed".to_vec(),
            ))
        })
        .with_description(Description::new("fixed").verb(Verb::Source));
        let space = EndpointSpace::new()
            .bind(Exact::new("urn:test:fixed"), fixed)
            .bind(Exact::new("urn:test:upper"), builtins::to_upper());
        let engine = Engine::new(Kernel::with_meta_renderer(
            Arc::new(space),
            Arc::new(JsonRenderer),
        ));
        assert_eq!(
            output(engine.eval("source urn:test:fixed")).unwrap(),
            "fixed"
        );
        for line in [
            "source urn:test:upper hello | urn:test:fixed",
            "source urn:test:fixed hello",
        ] {
            assert_eq!(
                output(engine.eval(line)),
                Err("urn:test:fixed takes no value.".to_string()),
                "{line}"
            );
        }
    }

    #[test]
    fn piped_and_positional_values_reach_one_input_or_fall_back_to_in() {
        for (description, name) in [
            (
                Description::new("echo")
                    .verb(Verb::Source)
                    .input(ArgSpec::new("text")),
                "text",
            ),
            (
                Description::new("echo")
                    .verb(Verb::Source)
                    .open_arguments("any name"),
                "in",
            ),
            (Description::new("echo"), "in"),
        ] {
            let echo = FnEndpoint::new("echo", move |inv: &Invocation<'_>| {
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    inv.inline_str(name).unwrap().as_bytes().to_vec(),
                ))
            })
            .with_description(description);
            let space = EndpointSpace::new()
                .bind(Exact::new("urn:test:echo"), echo)
                .bind(Exact::new("urn:test:upper"), builtins::to_upper());
            let engine = Engine::new(Kernel::with_meta_renderer(
                Arc::new(space),
                Arc::new(JsonRenderer),
            ));
            for line in [
                "source urn:test:upper hello | urn:test:echo",
                "source urn:test:echo HELLO",
            ] {
                assert_eq!(output(engine.eval(line)).unwrap(), "HELLO", "{line}");
                assert!(engine.last_contract_notes().is_empty());
            }
        }
    }

    /// ledger #1296: a by-value input reaching a `source` stage routes among the SOURCE
    /// action's arguments only, never onto another verb's.
    #[test]
    fn a_source_value_routes_among_the_source_actions_arguments_only() {
        use ikigai_core::{ActionSpec, Verb};
        let iri = Iri::parse("urn:test:x").unwrap();
        // (1) Source declares nothing, Sink declares `content`: refuse the value.
        let sink_only = Description::new("x")
            .action(ActionSpec::new(Verb::Source))
            .action(ActionSpec::new(Verb::Sink).input(ArgSpec::new("content")));
        assert_eq!(
            route_value_name(&iri, Some(&sink_only), &[]),
            Err("urn:test:x takes no value.".to_string())
        );
        // (2) Source's one argument `q` is named; Sink's `content` is not a place to go.
        let named = Description::new("x")
            .action(ActionSpec::new(Verb::Source).input(ArgSpec::new("q")))
            .action(ActionSpec::new(Verb::Sink).input(ArgSpec::new("content")));
        let err = route_value_name(&iri, Some(&named), &["q"]).unwrap_err();
        assert!(err.contains("already set by name"), "{err}");
        // (3) Source's optional `limit` beside a Delete-only `match`: `limit`, not ambiguous.
        let delete_beside = Description::new("x")
            .action(ActionSpec::new(Verb::Source).input(ArgSpec::new("limit").optional()))
            .action(ActionSpec::new(Verb::Delete).input(ArgSpec::new("match")));
        assert_eq!(
            route_value_name(&iri, Some(&delete_beside), &[]),
            Ok("limit".to_string())
        );
        // The union still RECOGNIZES every verb's names as `key=value` words.
        assert_eq!(
            declared_arguments(Some(&delete_beside)),
            vec!["limit", "match"]
        );
    }

    #[test]
    fn declared_arguments_includes_per_verb_action_inputs() {
        use ikigai_core::{ActionSpec, Verb};
        // A multi-verb endpoint that authors per-verb ActionSpecs (no flat inputs) — its
        // arguments must still be recognized as named args, deduped across verbs.
        let description = Description::new("space")
            .action(
                ActionSpec::new(Verb::Source)
                    .input(ArgSpec::new("tuple"))
                    .input(ArgSpec::new("match")),
            )
            .action(
                ActionSpec::new(Verb::Delete)
                    .input(ArgSpec::new("tuple"))
                    .input(ArgSpec::new("match")),
            );
        assert_eq!(
            declared_arguments(Some(&description)),
            vec!["tuple", "match"]
        );
    }

    /// A trace labels each span with the endpoint bound to its target, and NESTED
    /// routes share a prefix all the way down: `urn:repo:{repo}:pr:{n}` matches
    /// `urn:repo:acme:pr:12:explain` (its trailing `{n}` swallows `12:explain`), and
    /// the old scan compared only the literal head before the first `{`, so both
    /// children were labelled with the parent's endpoint. Most-specific-wins names
    /// each route for itself.
    #[test]
    fn endpoint_name_labels_a_nested_route_with_its_own_endpoint() {
        use ikigai_core::SpaceEntry;
        let entries = vec![
            SpaceEntry::new("urn:repo:{repo}:pr:{n}", "browse-pr"),
            SpaceEntry::new("urn:repo:{repo}:pr:{n}:explain", "browse-explain"),
            SpaceEntry::new("urn:status", "status"),
        ];
        let name = |target: &str| endpoint_name(&entries, &Iri::parse(target).unwrap());
        assert_eq!(name("urn:repo:acme:pr:12:explain"), "browse-explain");
        assert_eq!(name("urn:repo:acme:pr:12"), "browse-pr");
        assert_eq!(name("urn:status"), "status");
        assert_eq!(name("urn:nothing:here"), "?");
    }

    /// A pattern that doesn't parse as a template (here, ambiguous adjacent
    /// variables) can't be matched properly by anyone — it still labels by its
    /// literal head, the pre-existing scan kept as the fallback so no trace line
    /// regresses to `?`.
    #[test]
    fn endpoint_name_falls_back_to_the_literal_prefix_for_unparseable_patterns() {
        use ikigai_core::SpaceEntry;
        let entries = vec![SpaceEntry::new("urn:org:agenda:{a}{b}", "org-agenda")];
        assert_eq!(
            endpoint_name(&entries, &Iri::parse("urn:org:agenda:week").unwrap()),
            "org-agenda"
        );
    }

    // ---- `as-of=`: one temporal corridor per line (ledger #532) --------------------------

    /// 2026-09-25T18:00:00Z, the instant the tests pin.
    const PINNED: u64 = 1_790_359_200_000;
    /// The kernel's live clock — a different day, so a leak is visible in the digits.
    const LIVE: u64 = 1_790_512_496_000;

    /// `urn:test:clock` reads the time THROUGH THE INVOCATION, the way `urn:tz:now` does after
    /// this arc: pinned ⇒ immutable, live ⇒ uncacheable. `urn:test:stamp` appends the time to
    /// its piped input, so a later pipeline stage shows which clock IT saw.
    fn clock_endpoint() -> FnEndpoint {
        FnEndpoint::new("clock", |inv: &Invocation<'_>| {
            let now = inv.now().map(|t| t.as_millis()).unwrap_or(0);
            let repr =
                Representation::new(ReprType::new("text/plain"), now.to_string().into_bytes());
            Ok(if inv.clock_pinned() {
                repr.cacheable()
            } else {
                repr
            })
        })
        .with_description(Description::new("clock").verb(Verb::Source))
    }

    fn as_of_engine(doors: bool) -> Engine {
        let stamp = FnEndpoint::new("stamp", |inv: &Invocation<'_>| {
            let input = inv.inline_str("in").unwrap_or("");
            let now = inv.now().map(|t| t.as_millis()).unwrap_or(0);
            Ok(Representation::new(
                ReprType::new("text/plain"),
                format!("{input}|{now}").into_bytes(),
            ))
        })
        .with_description(
            Description::new("stamp")
                .verb(Verb::Source)
                .input(ArgSpec::new("in").summary("the value to stamp")),
        );
        let kernel = Kernel::with_meta_renderer(
            Arc::new(
                EndpointSpace::new()
                    .bind(Exact::new("urn:test:clock"), clock_endpoint())
                    .bind(Exact::new("urn:test:stamp"), stamp),
            ),
            Arc::new(JsonRenderer),
        )
        .with_clock(Arc::new(FixedClock::at(LIVE)));
        let engine = Engine::new(kernel);
        if doors {
            engine.with_as_of_doors(Arc::new(
                EndpointSpace::new().bind(Exact::new("urn:test:clock"), clock_endpoint()),
            ))
        } else {
            engine
        }
    }

    #[test]
    fn as_of_pins_every_stage_of_the_line_and_nothing_after_it() {
        let engine = as_of_engine(true);
        let pinned =
            output(engine.eval("source urn:test:clock as-of=2026-09-25T18:00Z | urn:test:stamp"));
        assert_eq!(
            pinned,
            Ok(format!("{PINNED}|{PINNED}")),
            "both stages ran in the corridor"
        );
        // The chain is the LINE's: the next line is live again.
        let live = output(engine.eval("source urn:test:clock | urn:test:stamp"));
        assert_eq!(live, Ok(format!("{LIVE}|{LIVE}")));
    }

    /// Where the word sits does not change what it means — the whole line is one chain —
    /// and two spellings of one instant are one instant, while two instants are refused.
    #[test]
    fn as_of_is_one_instant_per_line_wherever_it_is_written() {
        let engine = as_of_engine(true);
        assert_eq!(
            output(
                engine.eval("source urn:test:clock | urn:test:stamp as-of=2026-09-25T18:00:00Z")
            ),
            Ok(format!("{PINNED}|{PINNED}"))
        );
        assert_eq!(
            output(engine.eval(
                "source urn:test:clock as-of=2026-09-25T18:00Z | urn:test:stamp \
                 as-of=2026-09-25T11:00:00-07:00"
            )),
            Ok(format!("{PINNED}|{PINNED}"))
        );
        let two = output(engine.eval(
            "source urn:test:clock as-of=2026-09-25T18:00Z | urn:test:stamp as-of=2026-09-25T19:00Z",
        ))
        .unwrap_err();
        assert!(two.contains("names two"), "{two}");
    }

    #[test]
    fn a_fork_under_as_of_resolves_every_branch_in_the_corridor() {
        for engine in [
            as_of_engine(true),
            as_of_engine(true).with_spawner(Arc::new(InlineSpawner)),
        ] {
            let forked = output(engine.eval(
                "source urn:test:clock as-of=2026-09-25T18:00Z | ( urn:test:stamp ; urn:test:stamp )",
            ));
            assert_eq!(forked, Ok(format!("{PINNED}|{PINNED}\n{PINNED}|{PINNED}")));
        }
    }

    /// `cache` probes the corridor's partition: the as-of read is cached THERE (it is a pure
    /// function of the corridor's name) and the live read is not cached anywhere.
    #[test]
    fn cache_probes_the_corridors_partition() {
        let engine = as_of_engine(true);
        assert_eq!(
            output(engine.eval("cache urn:test:clock as-of=2026-09-25T18:00Z")),
            Ok("not cached".to_string())
        );
        output(engine.eval("source urn:test:clock as-of=2026-09-25T18:00Z")).unwrap();
        assert_eq!(
            output(engine.eval("cache urn:test:clock as-of=2026-09-25T18:00Z")),
            Ok("cached".to_string())
        );
        assert_eq!(
            output(engine.eval("cache urn:test:clock")),
            Ok("not cached".to_string()),
            "the root's partition never saw the as-of read"
        );
    }

    /// `trace` names the chain and the pinned clock in its header, and the kernel's own
    /// `SCOPE_NOTE` / `SCOPE_CLOCK_NOTE` ride on the node.
    #[test]
    fn trace_shows_the_corridor_and_its_clock() {
        let engine = as_of_engine(true);
        let traced = output(engine.eval("trace urn:test:clock as-of=2026-09-25T18:00Z")).unwrap();
        assert!(
            traced.contains("scope       urn:ctx:time:2026-09-25T18:00:00Z root"),
            "{traced}"
        );
        assert!(
            traced.contains(&format!(
                "{}=urn:ctx:time:2026-09-25T18:00:00Z root",
                ikigai_core::SCOPE_NOTE
            )),
            "{traced}"
        );
        assert!(
            traced.contains(&format!("{}={PINNED}", ikigai_core::SCOPE_CLOCK_NOTE)),
            "{traced}"
        );
        let plain = output(engine.eval("trace urn:test:clock")).unwrap();
        assert!(!plain.contains("scope"), "{plain}");
    }

    /// Refused, never ignored: an engine without time doors (a `--connect` session, the
    /// browser demo) must not answer an as-of line with the live time.
    #[test]
    fn as_of_without_time_doors_or_with_a_bad_instant_is_refused() {
        let bare = as_of_engine(false);
        let refused =
            output(bare.eval("source urn:test:clock as-of=2026-09-25T18:00Z")).unwrap_err();
        assert!(refused.contains("time doors"), "{refused}");
        let engine = as_of_engine(true);
        let bad = output(engine.eval("source urn:test:clock as-of=yesterday")).unwrap_err();
        assert!(bad.contains("is not an instant"), "{bad}");
        let early =
            output(engine.eval("source urn:test:clock as-of=1969-07-20T20:17Z")).unwrap_err();
        assert!(early.contains("before 1970"), "{early}");
    }

    #[test]
    fn the_corridor_is_named_for_the_canonical_instant() {
        assert_eq!(
            parse_as_of("2026-09-25T11:00-07:00").unwrap(),
            AsOf {
                canonical: "2026-09-25T18:00:00Z".to_string(),
                millis: PINNED
            }
        );
        assert_eq!(
            parse_as_of("2026-09-25T18:00:00.250Z").unwrap().canonical,
            "2026-09-25T18:00:00.250Z"
        );
    }
}
