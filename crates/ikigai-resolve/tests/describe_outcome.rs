//! A mount says why a peer's door has no description, and what it could not list, instead
//! of inventing a stand-in (ledger #5549). Over a real peer kernel, with the real Turtle
//! renderer, and a clock the test moves.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use futures::executor::block_on;
use ikigai_core::{
    Absence, ActionQuery, ArgSpec, Capability, Clock, ContractCaching, DescribeOutcome,
    Description, EndpointSpace, Error, Exact, FailureClass, Fallback, FnEndpoint, GapReason, Iri,
    Kernel, Persistence, ReprType, Representation, Request, Resolution, Scope, Space, SpaceEntry,
    Time, UnresolvedReason, UriTemplate, Verb,
};
use ikigai_resolve::{CacheStatus, MountedRemote, PeerHealth, Resolver, CONTRACT_TTL};
use ikigai_vocab::TurtleRenderer;

/// The words a peer's failure carries, which no face may repeat.
const PEER_WORDS: &str = "peer-secret-words";

/// A clock the test moves.
#[derive(Clone)]
struct Stepped(Arc<AtomicU64>);

impl Stepped {
    fn at(millis: u64) -> Self {
        Stepped(Arc::new(AtomicU64::new(millis)))
    }
    fn advance_secs(&self, secs: u64) {
        self.0.fetch_add(secs * 1_000, Ordering::SeqCst);
    }
}

impl Clock for Stepped {
    fn now(&self) -> Time {
        Time::from_millis(self.0.load(Ordering::SeqCst))
    }
}

/// How the peer's contract reads and listings answer.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    Healthy,
    /// Every `Meta` and every listing passes its deadline.
    Silent,
    /// Every `Meta` is refused with the peer's own words.
    Refusing,
}

/// The wire to a real peer kernel: reads always reach it; its `Meta` and its listing
/// answer as `mode` says. Counts the `Meta`s and listings it is asked for.
struct Wire {
    peer: Mutex<Arc<Kernel>>,
    mode: Mutex<Mode>,
    metas: AtomicUsize,
    listings: AtomicUsize,
}

impl Wire {
    fn to(peer: Arc<Kernel>) -> Arc<Self> {
        Arc::new(Wire {
            peer: Mutex::new(peer),
            mode: Mutex::new(Mode::Healthy),
            metas: AtomicUsize::new(0),
            listings: AtomicUsize::new(0),
        })
    }
    fn set(&self, mode: Mode) {
        *self.mode.lock().unwrap() = mode;
    }
    /// The peer is upgraded or rebound: the same wire reaches `peer` from now on.
    fn rebind(&self, peer: Arc<Kernel>) {
        *self.peer.lock().unwrap() = peer;
    }
    fn peer(&self) -> Arc<Kernel> {
        Arc::clone(&self.peer.lock().unwrap())
    }
    fn mode(&self) -> Mode {
        *self.mode.lock().unwrap()
    }
    /// The `Meta`s and listings asked for so far.
    fn asked(&self) -> usize {
        self.metas.load(Ordering::SeqCst) + self.listings.load(Ordering::SeqCst)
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
        if request.verb == Verb::Meta {
            self.metas.fetch_add(1, Ordering::SeqCst);
            match self.mode() {
                Mode::Healthy => {}
                Mode::Silent => return Err(Error::Timeout(format!("{PEER_WORDS}: no answer"))),
                Mode::Refusing => return Err(Error::Conflict(format!("{PEER_WORDS}: no"))),
            }
        }
        let peer = self.peer();
        let capability = capability.clone();
        // Off this thread, as over a wire: the peer's kernel blocks on its own executor.
        thread::spawn(move || Resolver::issue_as(&*peer, request, &capability))
            .join()
            .unwrap()
    }

    fn is_cached(&self, _request: &Request, _capability: &Capability) -> bool {
        false
    }

    fn entries(&self) -> Option<Vec<SpaceEntry>> {
        self.try_entries().ok().flatten()
    }

    fn try_entries(&self) -> Result<Option<Vec<SpaceEntry>>, Error> {
        self.listings.fetch_add(1, Ordering::SeqCst);
        if self.mode() == Mode::Silent {
            return Err(Error::Timeout(format!("{PEER_WORDS}: no listing")));
        }
        Ok(Kernel::entries(&self.peer()))
    }
}

fn text(body: &'static str) -> Representation {
    Representation::new(ReprType::new("text/plain"), body.as_bytes().to_vec())
}

/// The peer: `urn:quick` (anyone), `urn:gated` (needs `urn:cap:gated`) and the template
/// `urn:item:{id}`, each a `Source` producing text.
fn peer() -> Arc<Kernel> {
    let quick = FnEndpoint::new("quick", |_inv| Ok(text("quick"))).with_description(
        Description::new("quick")
            .verb(Verb::Source)
            .output("text/plain"),
    );
    let gated = FnEndpoint::new("gated", |_inv| Ok(text("gated"))).with_description(
        Description::new("gated")
            .verb(Verb::Source)
            .requires("urn:cap:gated")
            .output("text/plain"),
    );
    let item = FnEndpoint::new("item", |_inv| Ok(text("item"))).with_description(
        Description::new("item")
            .verb(Verb::Source)
            .input(ArgSpec::new("id"))
            .output("text/plain"),
    );
    Arc::new(Kernel::with_meta_renderer(
        Arc::new(
            EndpointSpace::new()
                .bind(Exact::new("urn:quick"), quick)
                .bind(Exact::new("urn:gated"), gated)
                .bind(UriTemplate::parse("urn:item:{id}").unwrap(), item),
        ),
        Arc::new(TurtleRenderer),
    ))
}

/// A local healthy door beside the mount.
fn local_space() -> Arc<dyn Space> {
    Arc::new(
        EndpointSpace::new().bind(
            Exact::new("urn:home:healthy"),
            FnEndpoint::new("healthy", |_inv| Ok(text("healthy"))).with_description(
                Description::new("healthy")
                    .verb(Verb::Source)
                    .output("text/plain"),
            ),
        ),
    )
}

/// A local kernel: the healthy local door, and the peer mounted at each of `prefixes`,
/// every mount sharing one peer-health record and the test's clock.
fn host(wire: &Arc<Wire>, prefixes: &[&str], clock: &Stepped) -> Kernel {
    let peers = PeerHealth::default();
    let mut spaces: Vec<Arc<dyn Space>> = vec![local_space()];
    for prefix in prefixes {
        spaces.push(Arc::new(
            MountedRemote::new(
                Arc::clone(wire) as Arc<dyn Resolver>,
                *prefix,
                "test://peer",
            )
            .sharing(&peers)
            .with_clock(Arc::new(clock.clone())),
        ));
    }
    Kernel::with_meta_renderer(Arc::new(Fallback::new(spaces)), Arc::new(TurtleRenderer))
        .with_clock(Arc::new(clock.clone()))
}

fn face(kernel: &Kernel, name: &str, capability: &Capability) -> String {
    // The text face: one door per line, through the real Turtle renderer's kernel.
    let request = Request::new(Verb::Source, Iri::parse(name).unwrap())
        .with_arg("as", ikigai_core::ArgRef::Inline(b"text/plain".to_vec()));
    let answer = block_on(kernel.issue(request, capability)).expect("the face");
    String::from_utf8(answer.bytes.to_vec()).unwrap()
}

fn catalog(kernel: &Kernel) -> String {
    // The catalog has one face, Turtle.
    let request = Request::new(Verb::Source, iri("urn:kernel:catalog"));
    let answer = block_on(kernel.issue(request, &Capability::root())).expect("the catalog");
    String::from_utf8(answer.bytes.to_vec()).unwrap()
}

/// Whether the catalog describes the endpoint `id` (it names endpoints by description id).
fn in_catalog(catalog: &str, id: &str) -> bool {
    catalog.contains(&format!("<urn:ikigai:endpoint:{id}>"))
}

fn actions(kernel: &Kernel, capability: &Capability) -> String {
    face(kernel, "urn:kernel:actions", capability)
}

fn walk_complete(kernel: &Kernel) -> bool {
    kernel.select_actions_walk(&ActionQuery::default()).complete
}

fn iri(name: &str) -> Iri {
    Iri::parse(name).unwrap()
}

/// No face repeats a stand-in or the peer's words.
fn assert_no_stand_in(face: &str) {
    assert!(!face.contains("contract unavailable"), "{face}");
    assert!(!face.contains("mount-unavailable"), "{face}");
    assert!(!face.contains(PEER_WORDS), "{face}");
}

#[test]
fn a_silent_peers_doors_are_missing_and_the_walk_is_not_complete() {
    let wire = Wire::to(peer());
    let clock = Stepped::at(1_000);
    let kernel = host(&wire, &["urn:far:"], &clock);
    wire.set(Mode::Silent);
    let (listed, offered) = (catalog(&kernel), actions(&kernel, &Capability::root()));
    assert!(!in_catalog(&listed, "quick"), "{listed}");
    assert!(
        in_catalog(&listed, "healthy"),
        "the healthy door stays: {listed}"
    );
    assert!(!offered.contains("urn:far:quick"), "{offered}");
    assert!(
        offered.contains("urn:home:healthy"),
        "the healthy door stays: {offered}"
    );
    for face in [&listed, &offered] {
        assert_no_stand_in(face);
    }
    assert!(
        !walk_complete(&kernel),
        "a silent peer leaves the walk partial"
    );
    assert!(matches!(
        kernel.describe_outcome(&iri("urn:far:quick")),
        DescribeOutcome::Unresolved(unresolved) if unresolved.reason == UnresolvedReason::Timeout
    ));

    // Not cached: after the cooldown the peer answers again, with no rebind.
    wire.set(Mode::Healthy);
    clock.advance_secs(31);
    let back = actions(&kernel, &Capability::root());
    assert!(back.contains("urn:far:quick"), "{back}");
    assert!(in_catalog(&catalog(&kernel), "quick"));
    assert!(walk_complete(&kernel));
}

#[test]
fn during_the_cooldown_the_remembered_reason_answers_without_asking() {
    let wire = Wire::to(peer());
    let clock = Stepped::at(1_000);
    let kernel = host(&wire, &["urn:far:"], &clock);
    wire.set(Mode::Silent);
    assert!(!walk_complete(&kernel));
    let asked = wire.asked();
    assert!(matches!(
        kernel.describe_outcome(&iri("urn:far:gated")),
        DescribeOutcome::Unresolved(unresolved) if unresolved.reason == UnresolvedReason::Timeout
    ));
    assert!(!walk_complete(&kernel));
    assert_eq!(
        wire.asked(),
        asked,
        "the cooldown answers: nothing more is asked"
    );
}

#[test]
fn one_silent_peer_under_two_prefixes_costs_one_deadline() {
    let wire = Wire::to(peer());
    let clock = Stepped::at(1_000);
    let kernel = host(&wire, &["urn:far:", "urn:also:"], &clock);
    wire.set(Mode::Silent);
    let offered = actions(&kernel, &Capability::root());
    assert_no_stand_in(&offered);
    assert!(offered.contains("urn:home:healthy"), "{offered}");
    assert_eq!(
        wire.asked(),
        1,
        "one listing met the deadline; nothing else was asked"
    );
}

#[test]
fn a_listing_that_fails_is_one_gap_at_the_origin_and_no_row() {
    let wire = Wire::to(peer());
    let clock = Stepped::at(1_000);
    let mount = MountedRemote::new(
        Arc::clone(&wire) as Arc<dyn Resolver>,
        "urn:far:",
        "test://peer",
    )
    .with_clock(Arc::new(clock.clone()));
    let good = mount.enumerate();
    assert!(good.gaps.is_empty(), "{good:?}");
    assert!(good
        .entries
        .iter()
        .any(|row| row.pattern == "urn:far:quick"));

    wire.set(Mode::Silent);
    let failed = mount.enumerate();
    assert!(failed.entries.is_empty(), "no invented row: {failed:?}");
    assert_eq!(failed.gaps.len(), 1, "{failed:?}");
    assert_eq!(
        failed.gaps[0].reason,
        GapReason::Failed(UnresolvedReason::Timeout)
    );
    assert_eq!(failed.gaps[0].at.as_deref(), Some("test://peer"));
    // During the cooldown, the same gap, without asking.
    let asked = wire.asked();
    assert_eq!(mount.enumerate().gaps, failed.gaps);
    assert_eq!(wire.asked(), asked);
    // `entries()` still answers what it answered before: the mount's one row.
    let rows = mount.entries().expect("a row");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].pattern, "urn:far:ikigai:mount-unavailable");
}

#[test]
fn a_peer_that_does_not_enumerate_is_one_opaque_gap() {
    struct NoListing(Arc<Kernel>);
    impl Resolver for NoListing {
        fn issue(&self, request: Request) -> Result<(Representation, CacheStatus), Error> {
            Resolver::issue(&*self.0, request)
        }
        fn is_cached(&self, _request: &Request, _capability: &Capability) -> bool {
            false
        }
        fn entries(&self) -> Option<Vec<SpaceEntry>> {
            None
        }
        fn try_entries(&self) -> Result<Option<Vec<SpaceEntry>>, Error> {
            Ok(None)
        }
    }
    let mount = MountedRemote::new(Arc::new(NoListing(peer())), "urn:far:", "test://peer");
    let listing = mount.enumerate();
    assert!(listing.entries.is_empty());
    assert_eq!(listing.gaps.len(), 1);
    assert_eq!(listing.gaps[0].reason, GapReason::Opaque);
    assert_eq!(listing.gaps[0].at.as_deref(), Some("test://peer"));
    assert!(mount.entries().is_none(), "entries() answers as before");
}

#[test]
fn a_name_the_peer_does_not_bind_is_absent_for_the_memo_bound_and_the_walk_stays_complete() {
    let wire = Wire::to(peer());
    let clock = Stepped::at(1_000);
    let kernel = host(&wire, &["urn:far:"], &clock);
    let outcome = kernel.describe_outcome(&iri("urn:far:nothing"));
    assert_eq!(
        outcome,
        DescribeOutcome::Absent(
            Absence::Unbound,
            Persistence::For(ContractCaching::MaxAge(CONTRACT_TTL))
        )
    );
    // The mount's own outcome, not core's miss: the mount hits every name under it.
    let Resolution::Hit(hit) = MountedRemote::new(
        Arc::clone(&wire) as Arc<dyn Resolver>,
        "urn:far:",
        "test://peer",
    )
    .resolve(
        &Request::new(Verb::Source, iri("urn:far:nothing")),
        &Scope::empty(),
    ) else {
        panic!("a mount hits every name under it");
    };
    assert_eq!(
        hit.endpoint.describe_outcome(),
        DescribeOutcome::Absent(
            Absence::Unbound,
            Persistence::For(ContractCaching::MaxAge(CONTRACT_TTL))
        )
    );
    assert!(walk_complete(&kernel));
}

#[test]
fn another_failure_is_classed_and_no_face_carries_the_peers_words() {
    let wire = Wire::to(peer());
    let clock = Stepped::at(1_000);
    let kernel = host(&wire, &["urn:far:"], &clock);
    wire.set(Mode::Refusing);
    assert!(matches!(
        kernel.describe_outcome(&iri("urn:far:quick")),
        DescribeOutcome::Unresolved(unresolved)
            if unresolved.reason == UnresolvedReason::Failed(FailureClass::Permanent)
    ));
    let (listed, offered) = (catalog(&kernel), actions(&kernel, &Capability::root()));
    assert!(!in_catalog(&listed, "quick"), "{listed}");
    assert!(in_catalog(&listed, "healthy"), "{listed}");
    assert!(!offered.contains("urn:far:quick"), "{offered}");
    assert!(offered.contains("urn:home:healthy"), "{offered}");
    for face in [&listed, &offered] {
        assert_no_stand_in(face);
    }
    let meta = Request::new(Verb::Meta, iri("urn:far:quick"));
    let error = block_on(kernel.issue(meta, &Capability::root())).unwrap_err();
    assert_eq!(error.class(), FailureClass::Permanent);
    assert!(!error.to_string().contains(PEER_WORDS), "{error}");
}

#[test]
fn a_peer_with_templates_silent_and_then_healthy() {
    let wire = Wire::to(peer());
    let clock = Stepped::at(1_000);
    let kernel = host(&wire, &["urn:far:"], &clock);
    wire.set(Mode::Silent);
    let (listed, offered) = (catalog(&kernel), actions(&kernel, &Capability::root()));
    assert!(!in_catalog(&listed, "item"), "{listed}");
    assert!(!offered.contains("urn:far:item:"), "{offered}");
    assert_no_stand_in(&listed);
    assert_no_stand_in(&offered);
    assert!(!walk_complete(&kernel));
    wire.set(Mode::Healthy);
    clock.advance_secs(31);
    // Back in the catalog at the next read, with no rebind.
    assert!(in_catalog(&catalog(&kernel), "item"));
    assert!(walk_complete(&kernel));
}

#[test]
fn a_caller_without_the_capability_sees_no_more_than_before() {
    let caller = Capability::scoped(["urn:cap:other"]);
    // Healthy: the gated door is not offered to this caller.
    let wire = Wire::to(peer());
    let healthy = actions(&host(&wire, &["urn:far:"], &Stepped::at(1_000)), &caller);
    assert!(!healthy.contains("urn:far:gated"), "{healthy}");
    assert!(healthy.contains("urn:far:quick"), "{healthy}");
    // Silent: no more than that, and no stand-in.
    let wire = Wire::to(peer());
    wire.set(Mode::Silent);
    let silent = actions(&host(&wire, &["urn:far:"], &Stepped::at(1_000)), &caller);
    assert!(!silent.contains("urn:far:gated"), "{silent}");
    assert!(!silent.contains("urn:far:quick"), "{silent}");
    assert!(silent.contains("urn:home:healthy"), "{silent}");
    assert_no_stand_in(&silent);
}

#[test]
fn a_peer_whose_meta_times_out_still_checks_each_source_itself() {
    let wire = Wire::to(peer());
    let clock = Stepped::at(1_000);
    let kernel = host(&wire, &["urn:far:"], &clock);
    wire.set(Mode::Silent);
    let source = || Request::new(Verb::Source, iri("urn:far:gated"));
    let allowed = Capability::scoped(["urn:cap:gated"]);
    let answer = block_on(kernel.issue(source(), &allowed)).expect("the peer allows it");
    assert_eq!(answer.bytes, b"gated");
    let refused = block_on(kernel.issue(source(), &Capability::scoped(["urn:cap:other"])))
        .expect_err("the peer refuses it");
    assert_eq!(refused.class(), FailureClass::Denied, "{refused}");
}

/// A peer that binds `urn:later` too, the way an upgraded peer does.
fn peer_with_later() -> Arc<Kernel> {
    let later = FnEndpoint::new("later", |_inv| Ok(text("later"))).with_description(
        Description::new("later")
            .verb(Verb::Source)
            .output("text/turtle"),
    );
    Arc::new(Kernel::with_meta_renderer(
        Arc::new(EndpointSpace::new().bind(Exact::new("urn:later"), later)),
        Arc::new(TurtleRenderer),
    ))
}

#[test]
fn a_view_onto_a_name_the_peer_does_not_bind_keeps_its_row_until_the_bound() {
    let wire = Wire::to(peer());
    let clock = Stepped::at(1_000);
    let kernel = host(&wire, &["urn:far:"], &clock).with_aliases(Arc::new(
        ikigai_core::AliasTable::new().exact_at_root("urn:home:view", "urn:far:later"),
    ));
    let view = iri("urn:home:view");
    let before = kernel.describe(&view).expect("the view keeps its own row");
    assert_eq!(before.id, "alias-view", "{before:?}");
    assert_eq!(
        before.contract_caching,
        ContractCaching::MaxAge(CONTRACT_TTL),
        "the view's own row stands only as long as the peer's miss"
    );
    let listed = catalog(&kernel);
    assert!(in_catalog(&listed, "alias-view"), "{listed}");
    assert!(
        walk_complete(&kernel),
        "a peer's bounded miss leaves the walk complete"
    );
    // The peer binds the name; within the bound the catalog keeps the view's own row.
    wire.rebind(peer_with_later());
    clock.advance_secs(4);
    assert_eq!(catalog(&kernel), listed, "kept until the bound");
    // Past the bound, the view takes the peer's contract, with no local rebind.
    clock.advance_secs(2);
    let after = catalog(&kernel);
    assert!(!in_catalog(&after, "alias-view"), "{after}");
    let described = kernel.describe(&view).expect("the peer's contract");
    assert_eq!(described.outputs, ["text/turtle"], "{described:?}");
}
