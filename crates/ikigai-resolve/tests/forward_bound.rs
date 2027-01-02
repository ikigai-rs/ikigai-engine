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

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use futures::executor::block_on;
use ikigai_core::{
    ArgRef, Capability, Clock, Description, Endpoint, EndpointSpace, Error, Exact, Fallback,
    FixedClock, FnEndpoint, Invocation, Iri, IssueContext, Kernel, MetaRenderer, ReprType,
    Representation, Request, Resolution, Scope, Space, SpaceEntry, Time, Verb,
};
use ikigai_resolve::{
    scoped_entries, CacheStatus, MountedRemote, Resolver, RunContext, FORWARDS_PER_REQUEST,
};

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
    /// How long each call and each listing takes on the peer's side, in milliseconds.
    delay: AtomicU64,
    /// Answer a listing as the real doors do, with [`scoped_entries`] (which lists twice).
    scoped: bool,
    /// How many listings were asked of the peer.
    listings: AtomicUsize,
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

    fn delay(&self) -> Duration {
        Duration::from_millis(self.delay.load(Ordering::SeqCst))
    }

    fn set_delay(&self, delay: Duration) {
        self.delay.store(delay.as_millis() as u64, Ordering::SeqCst);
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
        let delay = self.delay();
        thread::spawn(move || {
            thread::sleep(delay);
            Resolver::issue_as(&*peer, request, &capability)
        })
        .join()
        .expect("the peer's call thread")
    }

    fn is_cached(&self, _request: &Request, _capability: &Capability) -> bool {
        false
    }

    fn entries(&self) -> Option<Vec<SpaceEntry>> {
        self.listings.fetch_add(1, Ordering::SeqCst);
        let peer = self.peer();
        let (delay, scoped) = (self.delay(), self.scoped);
        thread::spawn(move || {
            thread::sleep(delay);
            if scoped {
                Some(scoped_entries(&peer, &Capability::root()))
            } else {
                Kernel::entries(&peer)
            }
        })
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

/// A loop's refusal as the host that started it answers it (ledger #5549): a peer's
/// `Meta` of a door whose contract it could not read is refused in that peer's kernel's
/// own words, of the bound's class (`retry-after`, no delay), so the bound's sentence,
/// which names the copies and the setting, is said on stderr by the host that reached it
/// and does not travel back over the mounts.
fn assert_refused_as_a_loop(answer: Result<Representation, Error>, target: &str, what: &str) {
    match answer {
        Err(Error::RetryAfter {
            delay: None,
            detail,
        }) => {
            assert!(detail.contains(target), "{what}: names {target}: {detail}");
        }
        other => panic!("{what}: expected the bound's refusal, got {other:?}"),
    }
}

// ---- A loop between two hosts --------------------------------------------------------------

/// Two kernels, each overriding `urn:shared:` to the other (section 1 of the mount design).
fn two_hosts_mounting_each_other() -> (Arc<Kernel>, Arc<Kernel>) {
    let (a, b, _, _) = two_hosts_over(false);
    (a, b)
}

/// [`two_hosts_mounting_each_other`], with the two wires (to `b`, to `a`), each answering a
/// listing with [`scoped_entries`] when `scoped`.
fn two_hosts_over(scoped: bool) -> (Arc<Kernel>, Arc<Kernel>, Arc<Wire>, Arc<Wire>) {
    let wire = || {
        Arc::new(Wire {
            scoped,
            ..Wire::default()
        })
    };
    let (to_b, to_a) = (wire(), wire());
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
    (a, b, to_b, to_a)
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
    let (a, _b, to_b, to_a) = two_hosts_over(false);
    let answer = within_a_second("source", move || {
        block_on(Kernel::issue(
            &a,
            source("urn:shared:x"),
            &Capability::root(),
        ))
    });
    assert_refused_as_a_loop(answer, "urn:shared:x", "source");
    // A peer's "not now" to the describe ends that hop: no forward follows it. Without that,
    // each of the eight places on each side fans out again and this took 322 forwards.
    let forwards = to_b.runs().len() + to_a.runs().len();
    assert!(forwards <= 40, "{forwards} forwards for one looping source");
}

#[test]
fn a_meta_of_a_looping_name_ends_with_the_refusal_within_a_second() {
    let (a, _b) = two_hosts_mounting_each_other();
    let answer = within_a_second("meta", move || {
        let meta = Request::new(Verb::Meta, Iri::parse("urn:shared:x").unwrap())
            .with_arg("as", ArgRef::Inline(b"application/json".to_vec()));
        block_on(Kernel::issue(&a, meta, &Capability::root()))
    });
    assert_refused_as_a_loop(answer, "urn:shared:x", "meta");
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

// ---- A listing over the real doors' scoped listing -------------------------------------------

#[test]
fn a_list_through_two_mounts_that_list_by_scope_ends_within_a_second_in_few_forwards() {
    let (a, _b, to_b, to_a) = two_hosts_over(true);
    let rows =
        within_a_second("scoped list", move || Kernel::entries(&a)).expect("the listing ends");
    // No invented row (ledger #5549): the listing the far host could not finish is a gap
    // in ITS walk, which the scoped listing it answers leaves out, and a gap does not
    // cross the wire (the wire is unchanged), so no stand-in row comes back either.
    assert!(
        !rows
            .iter()
            .any(|row| row.pattern.ends_with(":ikigai:mount-unavailable")),
        "no stand-in row: {rows:?}"
    );
    // `scoped_entries` lists twice per lap, so without a mount refusing new listings once
    // one was refused the count doubles at every lap.
    let listings = to_b.listings.load(Ordering::SeqCst) + to_a.listings.load(Ordering::SeqCst);
    assert!(listings <= 48, "{listings} listings forwarded for one list");
}

// ---- A refused answer is not kept ------------------------------------------------------------

/// A mount whose every call and listing takes `delay`, over a peer binding `urn:quick`.
fn a_mount_taking(delay: Duration) -> (Arc<Wire>, Arc<Kernel>) {
    let (peer, _) = a_slow_peer();
    let wire = Arc::new(Wire::default());
    wire.set_delay(delay);
    wire.connect(peer.wire.peer());
    let local = Arc::new(Kernel::with_meta_renderer(
        Arc::new(MountedRemote::new(wire.clone(), "urn:far:", "test://peer")),
        Arc::new(JsonMeta),
    ));
    (wire, local)
}

fn actions(local: &Kernel, capability: &Capability) -> String {
    let manifold = source("urn:kernel:actions");
    let answer = block_on(Kernel::issue(local, manifold, capability)).expect("the manifold");
    String::from_utf8(answer.bytes.to_vec()).unwrap()
}

#[test]
fn a_burst_of_callers_leaves_no_short_tool_list_behind() {
    let (wire, local) = a_mount_taking(Duration::from_millis(20));
    let callers: Vec<Capability> = (0..20)
        .map(|n| caller(&format!("urn:iki:principal:caller{n}")))
        .collect();
    let burst: Vec<_> = callers
        .iter()
        .cloned()
        .map(|capability| {
            let local = Arc::clone(&local);
            thread::spawn(move || actions(&local, &capability))
        })
        .collect();
    for read in burst {
        read.join().unwrap();
    }
    assert!(
        wire.listings.load(Ordering::SeqCst) < callers.len(),
        "the burst reaches the bound on listings"
    );
    // Quiet now: every caller's list has the peer's names, whatever the burst answered.
    wire.set_delay(Duration::ZERO);
    for capability in &callers {
        let list = actions(&local, capability);
        assert!(
            list.contains("urn:far:quick")
                && list.contains("urn:far:slow")
                && !list.contains("mount-unavailable")
                && !list.contains("contract unavailable"),
            "{:?}: {list}",
            capability.principal()
        );
    }
}

/// A transport whose peer is silent once, to the first listing or to the first contract read
/// (`Meta`), and answers after that.
struct SilentOnce {
    wire: Arc<Wire>,
    listing: AtomicBool,
    meta: AtomicBool,
}

impl Resolver for SilentOnce {
    fn issue(&self, request: Request) -> Result<(Representation, CacheStatus), Error> {
        self.wire.issue(request)
    }

    fn issue_as(
        &self,
        request: Request,
        capability: &Capability,
    ) -> Result<(Representation, CacheStatus), Error> {
        if request.verb == Verb::Meta && self.meta.swap(false, Ordering::SeqCst) {
            return Err(Error::Timeout("no answer".into()));
        }
        self.wire.issue_as(request, capability)
    }

    fn is_cached(&self, _request: &Request, _capability: &Capability) -> bool {
        false
    }

    fn entries(&self) -> Option<Vec<SpaceEntry>> {
        self.try_entries().ok().flatten()
    }

    fn try_entries(&self) -> Result<Option<Vec<SpaceEntry>>, Error> {
        if self.listing.swap(false, Ordering::SeqCst) {
            return Err(Error::Timeout("no answer".into()));
        }
        Ok(self.wire.entries())
    }
}

/// A clock the test moves.
#[derive(Clone)]
struct Stepped(Arc<std::sync::atomic::AtomicU64>);

impl Clock for Stepped {
    fn now(&self) -> Time {
        Time::from_millis(self.0.load(Ordering::SeqCst))
    }
}

/// A mount over a peer that is silent once (see [`SilentOnce`]), and its clock.
fn a_mount_silent_once(listing: bool, meta: bool) -> (Kernel, Stepped) {
    let (peer, _) = a_slow_peer();
    let clock = Stepped(Arc::new(1_000.into()));
    let transport = Arc::new(SilentOnce {
        wire: peer.wire.clone(),
        listing: AtomicBool::new(listing),
        meta: AtomicBool::new(meta),
    });
    let local = Kernel::with_meta_renderer(
        Arc::new(
            MountedRemote::new(transport, "urn:far:", "test://peer")
                .with_clock(Arc::new(clock.clone())),
        ),
        Arc::new(JsonMeta),
    )
    .with_clock(Arc::new(clock.clone()));
    (local, clock)
}

#[test]
fn a_peer_silent_once_is_back_in_the_catalog_after_the_cooldown() {
    let (local, clock) = a_mount_silent_once(true, false);
    let silent = actions(&local, &Capability::root());
    // A gap, not a stand-in row (ledger #5549).
    assert!(!silent.contains("mount-unavailable"), "{silent}");
    assert!(!silent.contains("urn:far:quick"), "{silent}");
    // Past the cooldown the peer is asked again, and it answers.
    clock.0.fetch_add(31_000, Ordering::SeqCst);
    let back = actions(&local, &Capability::root());
    assert!(back.contains("urn:far:quick"), "{back}");
    assert!(!back.contains("mount-unavailable"), "{back}");
}

#[test]
fn a_peer_silent_once_to_a_contract_read_is_described_again_after_the_cooldown() {
    let (local, clock) = a_mount_silent_once(false, true);
    // The placeholder contract declares no action, so the name is missing from the list.
    let silent = actions(&local, &Capability::root());
    assert!(!silent.contains("urn:far:quick"), "{silent}");
    clock.0.fetch_add(31_000, Ordering::SeqCst);
    let back = actions(&local, &Capability::root());
    assert!(back.contains("urn:far:quick"), "{back}");
}

// ---- A refused contract read does not guess --------------------------------------------------

/// A peer whose `urn:fetch` takes a NAME (`xsd:anyURI`) and echoes it; a local kernel that
/// mounts it and binds a document at `urn:doc`, each call taking 20 ms on the wire.
fn a_name_taking_peer() -> Arc<Kernel> {
    let fetch = FnEndpoint::new("fetch", |inv| {
        let src = match inv.request.args.get("src") {
            Some(ArgRef::Inline(bytes)) => bytes.clone(),
            other => return Err(Error::Endpoint(format!("src: {other:?}"))),
        };
        Ok(Representation::new(ReprType::new("text/plain"), src))
    })
    .with_description(
        Description::new("fetch")
            .verb(Verb::Source)
            .input(ikigai_core::ArgSpec::new("src").class("xsd:anyURI"))
            .output("text/plain"),
    );
    let peer = Arc::new(Kernel::with_meta_renderer(
        Arc::new(EndpointSpace::new().bind(Exact::new("urn:fetch"), fetch)),
        Arc::new(JsonMeta),
    ));
    let wire = Arc::new(Wire::default());
    wire.set_delay(Duration::from_millis(20));
    wire.connect(peer);
    let doc = FnEndpoint::new("doc", |_inv| {
        Ok(Representation::new(
            ReprType::new("text/plain"),
            b"the document's content".to_vec(),
        ))
    })
    .with_description(
        Description::new("doc")
            .verb(Verb::Source)
            .output("text/plain"),
    );
    Arc::new(Kernel::with_meta_renderer(
        Arc::new(Fallback::new(vec![
            Arc::new(MountedRemote::new(wire, "urn:far:", "test://peer")),
            Arc::new(EndpointSpace::new().bind(Exact::new("urn:doc"), doc)),
        ])),
        Arc::new(JsonMeta),
    ))
}

#[test]
fn a_forward_whose_contract_read_was_refused_sends_no_guessed_value() {
    for callers in [9, 20] {
        let local = a_name_taking_peer();
        let calls: Vec<_> = (0..callers)
            .map(|n| {
                let local = Arc::clone(&local);
                let capability = caller(&format!("urn:iki:principal:caller{n}"));
                thread::spawn(move || {
                    let request = source("urn:far:fetch")
                        .with_arg("src", ArgRef::Reference(Iri::parse("urn:doc").unwrap()));
                    block_on(Kernel::issue(&local, request, &capability))
                })
            })
            .collect();
        let mut refused = 0;
        for call in calls {
            match call.join().unwrap() {
                Ok(answer) => assert_eq!(answer.bytes, b"urn:doc", "{callers} callers"),
                Err(Error::RetryAfter {
                    delay: None,
                    detail,
                }) => {
                    assert!(detail.contains("mount.forwards.per_request"), "{detail}");
                    refused += 1;
                }
                Err(other) => panic!("{callers} callers: {other:?}"),
            }
        }
        assert!(refused < callers, "{callers} callers: some answer");
    }
}

// ---- `invoke`, reached directly --------------------------------------------------------------

/// A space that hands out its inner space's endpoints behind a wrapper that reaches them
/// through `invoke`, never `invoke_body`: the path a caller of `Endpoint::invoke` takes.
struct ViaInvoke(Arc<dyn Space>);

impl Space for ViaInvoke {
    fn resolve(&self, request: &Request, scope: &Scope) -> Resolution {
        self.0
            .resolve(request, scope)
            .map_endpoint(|inner| Arc::new(InvokeOnly(inner)) as Arc<dyn Endpoint>)
    }

    fn entries(&self) -> Option<Vec<SpaceEntry>> {
        self.0.entries()
    }

    fn enumerate(&self) -> ikigai_core::Enumeration {
        self.0.enumerate()
    }
}

struct InvokeOnly(Arc<dyn Endpoint>);

#[async_trait::async_trait]
impl Endpoint for InvokeOnly {
    async fn invoke(&self, inv: &Invocation<'_>) -> Result<Representation, Error> {
        self.0.invoke(inv).await
    }

    fn describe(&self) -> Description {
        self.0.describe()
    }

    fn meta_failure(&self) -> Option<Error> {
        self.0.meta_failure()
    }

    fn describe_outcome(&self) -> ikigai_core::DescribeOutcome {
        self.0.describe_outcome()
    }

    fn checks_arguments_remotely(&self) -> bool {
        self.0.checks_arguments_remotely()
    }
}

#[test]
fn invoke_takes_a_place_under_the_bound() {
    let (peer, _) = a_slow_peer();
    let local = Arc::new(Kernel::with_meta_renderer(
        Arc::new(ViaInvoke(Arc::new(MountedRemote::new(
            peer.wire.clone(),
            "urn:far:",
            "test://peer",
        )))),
        Arc::new(JsonMeta),
    ));
    let alice = caller("urn:iki:principal:alice");
    let request = slow("one");
    let held = hold(&local, &peer, &request, &alice, 8);
    let ninth = within_a_second("the ninth copy through invoke", {
        let local = Arc::clone(&local);
        move || block_on(Kernel::issue(&local, request, &alice))
    });
    assert_refused_by_the_bound(ninth, "urn:far:slow", "the ninth copy through invoke");
    let_go(peer, held);
}

#[test]
fn invoke_sends_the_mount_call_deadline() {
    let (peer, _) = a_slow_peer();
    let wire = peer.wire.clone();
    let local = Kernel::with_meta_renderer(
        Arc::new(ViaInvoke(Arc::new(
            MountedRemote::new(wire.clone(), "urn:far:", "test://peer")
                .call_deadline(Duration::from_secs(300)),
        ))),
        Arc::new(JsonMeta),
    );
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

// ---- A refused listing is not the peer's silence ---------------------------------------------

#[test]
fn a_listing_refused_by_the_bound_is_not_recorded_as_silence() {
    let (wire, local) = a_mount_taking(Duration::from_millis(600));
    // Eight listings reach the peer and are held there.
    let held: Vec<_> = (0..FORWARDS_PER_REQUEST)
        .map(|_| {
            let local = Arc::clone(&local);
            thread::spawn(move || Kernel::entries(&local))
        })
        .collect();
    let started = Instant::now();
    while wire.listings.load(Ordering::SeqCst) < FORWARDS_PER_REQUEST {
        assert!(started.elapsed() < Duration::from_secs(5), "eight listings");
        thread::sleep(Duration::from_millis(5));
    }
    // The ninth is refused by the bound, not sent.
    let rows = Kernel::entries(&local).unwrap();
    assert!(
        rows.iter()
            .any(|row| row.pattern == "urn:far:ikigai:mount-unavailable"),
        "{rows:?}"
    );
    assert_eq!(wire.listings.load(Ordering::SeqCst), FORWARDS_PER_REQUEST);
    // While those eight are still in flight, the peer is not taken for silent: a describe
    // asks it, and it answers with its contract.
    wire.set_delay(Duration::ZERO);
    let meta = Request::new(Verb::Meta, Iri::parse("urn:far:quick").unwrap())
        .with_arg("as", ArgRef::Inline(b"application/json".to_vec()));
    let answer = block_on(Kernel::issue(&local, meta, &Capability::root()));
    assert!(
        held.iter().any(|listing| !listing.is_finished()),
        "asked while listings are in flight"
    );
    answer.expect("the peer describes its name: a refused listing is not its silence");
    for listing in held {
        listing.join().unwrap();
    }
}

// ---- A contract that can never be read does not stop the catalog being kept ------------------

/// A `Meta` face that is not JSON: the answer of a peer below `ikigai-vocab` 0.1.47.
struct TurtleMeta;

impl MetaRenderer for TurtleMeta {
    fn render(
        &self,
        _description: &Description,
        _target: &ReprType,
    ) -> ikigai_core::Result<Representation> {
        Ok(Representation::new(
            ReprType::new("text/turtle"),
            b"<urn:x> a <urn:y> .".to_vec(),
        ))
    }
}

#[test]
fn a_contract_that_can_never_be_read_leaves_the_catalog_kept() {
    let mut space = EndpointSpace::new();
    for n in 0..20 {
        space = space.bind(
            Exact::new(format!("urn:name{n}")),
            FnEndpoint::new("name", |_inv| {
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    b"x".to_vec(),
                ))
            })
            .with_description(
                Description::new("name")
                    .verb(Verb::Source)
                    .output("text/plain"),
            ),
        );
    }
    let peer = Arc::new(Kernel::with_meta_renderer(
        Arc::new(space),
        Arc::new(TurtleMeta),
    ));
    let wire = Wire::to(peer);
    let local = Kernel::with_meta_renderer(
        Arc::new(MountedRemote::new(wire.clone(), "urn:far:", "test://peer")),
        Arc::new(JsonMeta),
    );
    let catalog = || {
        block_on(Kernel::issue(
            &local,
            source("urn:kernel:catalog"),
            &Capability::root(),
        ))
        .expect("the catalog")
    };
    catalog();
    let (calls, listings) = (wire.runs().len(), wire.listings.load(Ordering::SeqCst));
    assert!(
        calls >= 20,
        "the first read asks for each contract: {calls}"
    );
    catalog();
    assert_eq!(
        (wire.runs().len(), wire.listings.load(Ordering::SeqCst)),
        (calls, listings),
        "the second read asks the peer nothing"
    );
}

// ---- A "not now" to the describe ------------------------------------------------------------

/// A transport whose peer answers `Meta` with "not now" `refusals` times, then as the wire.
struct NotNow {
    wire: Arc<Wire>,
    refusals: AtomicUsize,
}

impl Resolver for NotNow {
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
        // One caller at a time in these tests, so a load and a sub are enough.
        if request.verb == Verb::Meta && self.refusals.load(Ordering::SeqCst) > 0 {
            self.refusals.fetch_sub(1, Ordering::SeqCst);
            return Err(Error::RetryAfter {
                delay: None,
                detail: "the peer says not now".into(),
            });
        }
        self.wire.issue_as_in_run(request, capability, run)
    }

    fn is_cached(&self, _request: &Request, _capability: &Capability) -> bool {
        false
    }

    fn entries(&self) -> Option<Vec<SpaceEntry>> {
        self.wire.entries()
    }
}

/// A mount through [`ViaInvoke`] over a peer that says "not now" to `refusals` describes, with
/// `retry` placing a retry of one directly around each mounted endpoint.
fn a_mount_told_not_now(refusals: usize, retry: bool) -> (Arc<Wire>, Kernel) {
    let (peer, _) = a_slow_peer();
    let wire = peer.wire.clone();
    let mount: Arc<dyn Space> = Arc::new(MountedRemote::new(
        Arc::new(NotNow {
            wire: wire.clone(),
            refusals: AtomicUsize::new(refusals),
        }),
        "urn:far:",
        "test://peer",
    ));
    let space: Arc<dyn Space> = if retry {
        Arc::new(RetryOnce(mount))
    } else {
        Arc::new(ViaInvoke(mount))
    };
    (wire, Kernel::with_meta_renderer(space, Arc::new(JsonMeta)))
}

fn sources_forwarded(wire: &Wire) -> usize {
    wire.runs()
        .iter()
        .filter(|(verb, _)| *verb == Verb::Source)
        .count()
}

#[test]
fn invoke_sends_no_forward_after_the_peer_said_not_now_to_the_describe() {
    let (wire, local) = a_mount_told_not_now(usize::MAX, false);
    let answer = block_on(Kernel::issue(
        &local,
        source("urn:far:quick"),
        &Capability::root(),
    ));
    assert!(
        matches!(&answer, Err(Error::RetryAfter { detail, .. }) if detail.contains("not now")),
        "{answer:?}"
    );
    assert_eq!(sources_forwarded(&wire), 0, "no forward after \"not now\"");
}

/// A space whose endpoints call their inner endpoint's `invoke` once more when it answers
/// "not now": a retry placed directly around a mounted endpoint.
struct RetryOnce(Arc<dyn Space>);

impl Space for RetryOnce {
    fn resolve(&self, request: &Request, scope: &Scope) -> Resolution {
        self.0
            .resolve(request, scope)
            .map_endpoint(|inner| Arc::new(RetriedOnce(inner)) as Arc<dyn Endpoint>)
    }

    fn entries(&self) -> Option<Vec<SpaceEntry>> {
        self.0.entries()
    }

    fn enumerate(&self) -> ikigai_core::Enumeration {
        self.0.enumerate()
    }
}

struct RetriedOnce(Arc<dyn Endpoint>);

#[async_trait::async_trait]
impl Endpoint for RetriedOnce {
    async fn invoke(&self, inv: &Invocation<'_>) -> Result<Representation, Error> {
        match self.0.invoke(inv).await {
            Err(Error::RetryAfter { .. }) => self.0.invoke(inv).await,
            answer => answer,
        }
    }

    fn describe(&self) -> Description {
        self.0.describe()
    }

    fn meta_failure(&self) -> Option<Error> {
        self.0.meta_failure()
    }

    fn describe_outcome(&self) -> ikigai_core::DescribeOutcome {
        self.0.describe_outcome()
    }

    fn checks_arguments_remotely(&self) -> bool {
        self.0.checks_arguments_remotely()
    }
}

#[test]
fn a_retry_directly_around_a_mount_reaches_the_peer() {
    let (wire, local) = a_mount_told_not_now(1, true);
    let answer = block_on(Kernel::issue(
        &local,
        source("urn:far:quick"),
        &Capability::root(),
    ))
    .expect("the retry is answered");
    assert_eq!(answer.bytes, b"quick");
    assert_eq!(
        sources_forwarded(&wire),
        1,
        "the second call reaches the peer"
    );
}

/// Each wrapping space here forwards a listing's gaps as well as its rows (ledger #5549).
#[test]
fn the_wrapping_spaces_forward_their_gaps() {
    ikigai_core::assert_enumerate_forwarded(|inner| Arc::new(ViaInvoke(inner)));
    ikigai_core::assert_enumerate_forwarded(|inner| Arc::new(RetryOnce(inner)));
}
