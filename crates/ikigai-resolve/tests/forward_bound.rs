//! The bound on forwards through a mount (ledger #5604): per caller and identical request,
//! 8 in flight, refused at once with `RetryAfter { delay: None }`.
//!
//! ★ **The transport here stands in for ikigai-cli's pooled Unix-socket mount (build item
//! 1).** Every call runs on a thread of its own and nothing serializes them, so any number of
//! requests are in flight through one mount at once, as they are once a mount takes a
//! connection from a pool instead of waiting on its one connection under a lock. It is the
//! case where the bound is reachable. It records the run each call carried, which is what a
//! wire v9 client sends as `time_left_ms`.

#![allow(
    clippy::disallowed_methods,
    reason = "a native-only test: it bounds how long a loop runs on the wall clock, across threads"
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use futures::executor::block_on;
use ikigai_core::{
    ArgRef, Capability, Description, EndpointSpace, Error, Exact, FixedClock, FnEndpoint, Iri,
    IssueContext, Kernel, MetaRenderer, ReprType, Representation, Request, SpaceEntry, Time, Verb,
};
use ikigai_resolve::{CacheStatus, MountedRemote, Resolver, RunContext, FORWARDS_PER_REQUEST};

/// A JSON face for `Meta`, which is what a mount reads its peer's contract from.
struct JsonMeta;

impl MetaRenderer for JsonMeta {
    fn render(
        &self,
        description: &Description,
        _target: &ReprType,
    ) -> ikigai_core::Result<Representation> {
        let bytes = serde_json::to_vec(description).map_err(|e| Error::Endpoint(e.to_string()))?;
        Ok(Representation::new(
            ReprType::new("application/json"),
            bytes,
        ))
    }
}

/// A transport to an in-process kernel with no bound of its own: each call on a new thread.
#[derive(Default)]
struct Wire {
    peer: OnceLock<Arc<Kernel>>,
    /// The verb and run of every call, in order.
    runs: Mutex<Vec<(Verb, RunContext)>>,
}

impl Wire {
    fn to(peer: Arc<Kernel>) -> Arc<Self> {
        let wire = Arc::new(Wire::default());
        wire.connect(peer);
        wire
    }

    fn connect(&self, peer: Arc<Kernel>) {
        let _ = self.peer.set(peer);
    }

    fn peer(&self) -> Arc<Kernel> {
        Arc::clone(self.peer.get().expect("connected"))
    }

    fn runs(&self) -> Vec<(Verb, RunContext)> {
        self.runs.lock().unwrap().clone()
    }
}

impl Resolver for Wire {
    fn issue(&self, request: Request) -> Result<(Representation, CacheStatus), Error> {
        self.issue_as(request, &Capability::root())
    }

    fn issue_as(
        &self,
        request: Request,
        capability: &Capability,
    ) -> Result<(Representation, CacheStatus), Error> {
        self.issue_as_in_run(request, capability, &RunContext::default())
    }

    fn issue_as_in_run(
        &self,
        request: Request,
        capability: &Capability,
        run: &RunContext,
    ) -> Result<(Representation, CacheStatus), Error> {
        self.runs.lock().unwrap().push((request.verb, *run));
        let peer = self.peer();
        let capability = capability.clone();
        thread::spawn(move || Resolver::issue_as(&*peer, request, &capability))
            .join()
            .expect("the peer's call thread")
    }

    fn is_cached(&self, _request: &Request, _capability: &Capability) -> bool {
        false
    }

    fn entries(&self) -> Option<Vec<SpaceEntry>> {
        let peer = self.peer();
        thread::spawn(move || Kernel::entries(&peer))
            .join()
            .expect("the peer's listing thread")
    }
}

fn source(target: &str) -> Request {
    Request::new(Verb::Source, Iri::parse(target).unwrap())
}

fn assert_refused_by_the_bound(answer: Result<Representation, Error>, target: &str, what: &str) {
    match answer {
        Err(Error::RetryAfter {
            delay: None,
            detail,
        }) => {
            for needle in [target, "8 times", "mount.forwards.per_request"] {
                assert!(detail.contains(needle), "{what}: names {needle}: {detail}");
            }
        }
        other => panic!("{what}: expected the bound's refusal, got {other:?}"),
    }
}

// ---- A loop between two hosts --------------------------------------------------------------

/// Two kernels, each overriding `urn:shared:` to the other (section 1 of the mount design).
fn two_hosts_mounting_each_other() -> (Arc<Kernel>, Arc<Kernel>) {
    let to_b = Arc::new(Wire::default());
    let to_a = Arc::new(Wire::default());
    let a = Arc::new(Kernel::with_meta_renderer(
        Arc::new(MountedRemote::overriding(
            to_b.clone(),
            "urn:shared:",
            "test://b",
        )),
        Arc::new(JsonMeta),
    ));
    let b = Arc::new(Kernel::with_meta_renderer(
        Arc::new(MountedRemote::overriding(
            to_a.clone(),
            "urn:shared:",
            "test://a",
        )),
        Arc::new(JsonMeta),
    ));
    to_b.connect(Arc::clone(&b));
    to_a.connect(Arc::clone(&a));
    (a, b)
}

/// Run `call` on a thread and fail if it takes longer than a second.
fn within_a_second<T: Send + 'static>(what: &str, call: impl FnOnce() -> T + Send + 'static) -> T {
    let (done, answer) = mpsc::channel();
    let started = Instant::now();
    thread::spawn(move || {
        let _ = done.send(call());
    });
    let answer = answer
        .recv_timeout(Duration::from_secs(1))
        .unwrap_or_else(|_| panic!("{what} did not end within 1 s"));
    assert!(started.elapsed() < Duration::from_secs(1), "{what}");
    answer
}

#[test]
fn a_source_of_a_looping_name_ends_with_the_refusal_within_a_second() {
    let (a, _b) = two_hosts_mounting_each_other();
    let answer = within_a_second("source", move || {
        block_on(Kernel::issue(
            &a,
            source("urn:shared:x"),
            &Capability::root(),
        ))
    });
    assert_refused_by_the_bound(answer, "urn:shared:x", "source");
}

#[test]
fn a_meta_of_a_looping_name_ends_with_the_refusal_within_a_second() {
    let (a, _b) = two_hosts_mounting_each_other();
    let answer = within_a_second("meta", move || {
        let meta = Request::new(Verb::Meta, Iri::parse("urn:shared:x").unwrap())
            .with_arg("as", ArgRef::Inline(b"application/json".to_vec()));
        block_on(Kernel::issue(&a, meta, &Capability::root()))
    });
    assert_refused_by_the_bound(answer, "urn:shared:x", "meta");
}

#[test]
fn a_list_through_a_looping_mount_ends_with_the_refusal_within_a_second() {
    let (a, _b) = two_hosts_mounting_each_other();
    let rows = within_a_second("list", move || Kernel::entries(&a))
        .expect("the mount says what it could not list");
    // The listing ends, and the mount's row says its peer's names are missing: the refusal
    // itself is the line the mount writes on stderr once (the reason a row carries is the
    // mount's health record, which a refusal by the bound leaves untouched).
    assert!(
        rows.iter()
            .any(|row| row.pattern == "urn:shared:ikigai:mount-unavailable"),
        "a row names the unlisted mount: {rows:?}"
    );
}

// ---- The ninth concurrent copy ---------------------------------------------------------------

/// A peer whose `urn:slow` holds every call until `open` is dropped or sent to, and counts the
/// calls that reached it; `urn:quick` answers at once.
struct SlowPeer {
    arrived: Arc<AtomicUsize>,
    release: mpsc::Sender<()>,
    wire: Arc<Wire>,
}

fn a_slow_peer() -> (SlowPeer, Arc<Kernel>) {
    let arrived = Arc::new(AtomicUsize::new(0));
    let (release, gate) = mpsc::channel::<()>();
    let gate = Arc::new(Mutex::new(gate));
    let counted = Arc::clone(&arrived);
    let slow = FnEndpoint::new("slow", move |_inv| {
        counted.fetch_add(1, Ordering::SeqCst);
        // Wait until the test lets go (a send or the sender's drop), then let the next go too.
        let _ = gate.lock().unwrap().recv_timeout(Duration::from_secs(10));
        Ok(Representation::new(
            ReprType::new("text/plain"),
            b"slow".to_vec(),
        ))
    })
    .with_description(
        Description::new("slow")
            .verb(Verb::Source)
            .input(ikigai_core::ArgSpec::new("q"))
            .output("text/plain"),
    );
    let quick = FnEndpoint::new("quick", |_inv| {
        Ok(Representation::new(
            ReprType::new("text/plain"),
            b"quick".to_vec(),
        ))
    })
    .with_description(
        Description::new("quick")
            .verb(Verb::Source)
            .output("text/plain"),
    );
    let peer = Arc::new(Kernel::with_meta_renderer(
        Arc::new(
            EndpointSpace::new()
                .bind(Exact::new("urn:slow"), slow)
                .bind(Exact::new("urn:quick"), quick),
        ),
        Arc::new(JsonMeta),
    ));
    let wire = Wire::to(peer);
    let local = Arc::new(Kernel::with_meta_renderer(
        Arc::new(MountedRemote::new(wire.clone(), "urn:far:", "test://peer")),
        Arc::new(JsonMeta),
    ));
    (
        SlowPeer {
            arrived,
            release,
            wire,
        },
        local,
    )
}

fn caller(principal: &str) -> Capability {
    Capability::scoped(["urn:cap:test"])
        .with_principal(principal)
        .unwrap()
}

fn slow(q: &str) -> Request {
    source("urn:far:slow").with_arg("q", ArgRef::Inline(q.as_bytes().to_vec()))
}

/// Start `n` copies of `request` for `capability`, and wait until all of them reach the peer.
fn hold(
    local: &Arc<Kernel>,
    peer: &SlowPeer,
    request: &Request,
    capability: &Capability,
    n: usize,
) -> Vec<thread::JoinHandle<Result<Representation, Error>>> {
    let before = peer.arrived.load(Ordering::SeqCst);
    let held = (0..n)
        .map(|_| {
            let local = Arc::clone(local);
            let request = request.clone();
            let capability = capability.clone();
            thread::spawn(move || block_on(Kernel::issue(&local, request, &capability)))
        })
        .collect();
    let started = Instant::now();
    while peer.arrived.load(Ordering::SeqCst) < before + n {
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "{n} copies reach the peer"
        );
        thread::sleep(Duration::from_millis(5));
    }
    held
}

fn let_go(peer: SlowPeer, held: Vec<thread::JoinHandle<Result<Representation, Error>>>) {
    drop(peer.release);
    for copy in held {
        assert_eq!(
            copy.join().unwrap().expect("a held copy answers").bytes,
            b"slow"
        );
    }
}

#[test]
fn the_ninth_concurrent_copy_by_one_caller_is_refused_and_the_eighth_is_not() {
    assert_eq!(FORWARDS_PER_REQUEST, 8);
    let (peer, local) = a_slow_peer();
    let alice = caller("urn:iki:principal:alice");
    let request = slow("one");
    // Seven, then the eighth: all eight reach the peer.
    let mut held = hold(&local, &peer, &request, &alice, 7);
    held.extend(hold(&local, &peer, &request, &alice, 1));
    // The ninth is refused at once, and never reaches the peer.
    let arrived = peer.arrived.load(Ordering::SeqCst);
    let ninth = within_a_second("the ninth copy", {
        let local = Arc::clone(&local);
        let alice = alice.clone();
        move || block_on(Kernel::issue(&local, request, &alice))
    });
    assert_refused_by_the_bound(ninth, "urn:far:slow", "the ninth copy");
    assert_eq!(peer.arrived.load(Ordering::SeqCst), arrived);
    let_go(peer, held);
}

#[test]
fn other_callers_names_and_arguments_answer_while_eight_are_in_flight() {
    let (peer, local) = a_slow_peer();
    let alice = caller("urn:iki:principal:alice");
    let bob = caller("urn:iki:principal:bob");
    let held = hold(&local, &peer, &slow("one"), &alice, 8);

    // The same caller's read of another name answers.
    let quick =
        block_on(Kernel::issue(&local, source("urn:far:quick"), &alice)).expect("another name");
    assert_eq!(quick.bytes, b"quick");
    // Another caller's copy of the same request is forwarded, and so is the same caller's
    // request for the same name with another argument: both reach the peer.
    let more = [
        hold(&local, &peer, &slow("one"), &bob, 1),
        hold(&local, &peer, &slow("two"), &alice, 1),
    ];
    let_go(
        peer,
        held.into_iter().chain(more.into_iter().flatten()).collect(),
    );
}

#[test]
fn the_bound_is_settable_and_zero_removes_it() {
    for (limit, refused_at) in [(2, Some(2)), (0, None)] {
        let (peer, local) = a_slow_peer();
        // Rebuild the local kernel with the bound set.
        let local = {
            drop(local);
            Arc::new(Kernel::with_meta_renderer(
                Arc::new(
                    MountedRemote::new(peer.wire.clone(), "urn:far:", "test://peer")
                        .forwards_per_request(limit),
                ),
                Arc::new(JsonMeta),
            ))
        };
        let request = slow("one");
        let held = hold(&local, &peer, &request, &Capability::root(), 2);
        let next = thread::spawn({
            let local = Arc::clone(&local);
            let request = request.clone();
            move || block_on(Kernel::issue(&local, request, &Capability::root()))
        });
        match refused_at {
            Some(_) => match next.join().unwrap() {
                Err(Error::RetryAfter {
                    delay: None,
                    detail,
                }) => {
                    assert!(detail.contains("2 times"), "{detail}")
                }
                other => panic!("limit {limit}: expected a refusal, got {other:?}"),
            },
            None => {
                let started = Instant::now();
                while peer.arrived.load(Ordering::SeqCst) < 3 {
                    assert!(started.elapsed() < Duration::from_secs(5), "unbounded");
                    thread::sleep(Duration::from_millis(5));
                }
                let SlowPeer { release, .. } = peer;
                drop(release);
                for copy in held.into_iter().chain([next]) {
                    copy.join().unwrap().expect("answers");
                }
                continue;
            }
        }
        let_go(peer, held);
    }
}

#[test]
fn a_refused_copy_frees_nothing_and_an_answered_one_frees_its_place() {
    let (peer, local) = a_slow_peer();
    let request = slow("one");
    let held = hold(&local, &peer, &request, &Capability::root(), 8);
    let refused = block_on(Kernel::issue(&local, request.clone(), &Capability::root()));
    assert!(
        matches!(refused, Err(Error::RetryAfter { .. })),
        "{refused:?}"
    );
    // One answers: its place is free again, and one more copy is forwarded.
    peer.release.send(()).unwrap();
    let started = Instant::now();
    while held.iter().all(|copy| !copy.is_finished()) {
        assert!(started.elapsed() < Duration::from_secs(5), "one answers");
        thread::sleep(Duration::from_millis(5));
    }
    let more = hold(&local, &peer, &request, &Capability::root(), 1);
    let_go(peer, held.into_iter().chain(more).collect());
}

// ---- The deadline a forward carries --------------------------------------------------------

/// A mount with a 300 s call deadline over a peer that answers at once.
fn a_quick_mount(clock_at: u64) -> (Arc<Wire>, Kernel) {
    let (peer, _) = a_slow_peer();
    let wire = peer.wire.clone();
    let local = Kernel::with_meta_renderer(
        Arc::new(
            MountedRemote::new(wire.clone(), "urn:far:", "test://peer")
                .call_deadline(Duration::from_secs(300)),
        ),
        Arc::new(JsonMeta),
    )
    .with_clock(Arc::new(FixedClock::at(clock_at)));
    (wire, local)
}

fn last_source_run(wire: &Wire) -> RunContext {
    wire.runs()
        .into_iter()
        .rev()
        .find(|(verb, _)| *verb == Verb::Source)
        .expect("a Source was forwarded")
        .1
}

#[test]
fn a_read_with_no_deadline_sends_the_mount_call_deadline() {
    let (wire, local) = a_quick_mount(1_000);
    block_on(Kernel::issue(
        &local,
        source("urn:far:quick"),
        &Capability::root(),
    ))
    .unwrap();
    assert_eq!(
        last_source_run(&wire).time_left,
        Some(Duration::from_secs(300))
    );
}

#[test]
fn a_read_with_its_own_deadline_keeps_that_deadline() {
    let (wire, local) = a_quick_mount(1_000);
    let context = IssueContext::new().with_not_after(Time::from_millis(1_400));
    block_on(Kernel::issue_with_context(
        &local,
        source("urn:far:quick"),
        &Capability::root(),
        context,
    ))
    .unwrap();
    assert_eq!(
        last_source_run(&wire).time_left,
        Some(Duration::from_millis(400))
    );
}

#[test]
fn a_describe_carries_a_time_left() {
    let (wire, local) = a_quick_mount(1_000);
    let meta = Request::new(Verb::Meta, Iri::parse("urn:far:quick").unwrap());
    block_on(Kernel::issue(&local, meta, &Capability::root())).unwrap();
    let (_, run) = wire
        .runs()
        .into_iter()
        .find(|(verb, _)| *verb == Verb::Meta)
        .expect("a Meta was forwarded");
    // The mount's call deadline: a Meta is resolved with no run in hand (see the PR).
    assert_eq!(run.time_left, Some(Duration::from_secs(300)));
}

#[test]
fn a_mount_with_no_call_deadline_sends_no_time_left_as_before() {
    let (peer, _) = a_slow_peer();
    let wire = peer.wire.clone();
    let local = Kernel::new(Arc::new(MountedRemote::new(
        wire.clone(),
        "urn:far:",
        "test://peer",
    )));
    block_on(Kernel::issue(
        &local,
        source("urn:far:quick"),
        &Capability::root(),
    ))
    .unwrap();
    assert_eq!(last_source_run(&wire), RunContext::default());
}

// ---- An older peer -------------------------------------------------------------------------

/// A peer below wire v9 (section 6.3): its resolver takes no run, so `issue_as_in_run` is the
/// trait's default, which drops the run and resolves as `issue_as`.
struct OlderPeer(Arc<Kernel>);

impl Resolver for OlderPeer {
    fn issue(&self, request: Request) -> Result<(Representation, CacheStatus), Error> {
        self.issue_as(request, &Capability::root())
    }

    fn issue_as(
        &self,
        request: Request,
        capability: &Capability,
    ) -> Result<(Representation, CacheStatus), Error> {
        let peer = Arc::clone(&self.0);
        let capability = capability.clone();
        thread::spawn(move || Resolver::issue_as(&*peer, request, &capability))
            .join()
            .unwrap()
    }

    fn is_cached(&self, _request: &Request, _capability: &Capability) -> bool {
        false
    }

    fn entries(&self) -> Option<Vec<SpaceEntry>> {
        Kernel::entries(&self.0)
    }
}

#[test]
fn an_older_peer_answers_with_the_deadline_and_the_bound_in_place() {
    let (peer, _) = a_slow_peer();
    let older = Arc::new(OlderPeer(peer.wire.peer()));
    let local = Kernel::with_meta_renderer(
        Arc::new(
            MountedRemote::new(older, "urn:far:", "test://older")
                .call_deadline(Duration::from_secs(300)),
        ),
        Arc::new(JsonMeta),
    );
    let answer = block_on(Kernel::issue(
        &local,
        source("urn:far:quick"),
        &Capability::root(),
    ))
    .expect("an older peer answers");
    assert_eq!(answer.bytes, b"quick");
    let meta = Request::new(Verb::Meta, Iri::parse("urn:far:quick").unwrap());
    block_on(Kernel::issue(&local, meta, &Capability::root())).expect("and describes");
}
