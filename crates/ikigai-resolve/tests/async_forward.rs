use std::future::Future;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::task::{Context, Poll};

use async_trait::async_trait;
use futures::{channel::oneshot, task::noop_waker};
use ikigai_core::{
    Capability, Description, Error, Iri, Kernel, ReprType, Representation, Request, SpaceEntry,
    Verb,
};
use ikigai_resolve::{CacheStatus, MountedRemote, Resolver, RunContext};

struct Peer {
    pending: AtomicUsize,
    releases: Mutex<Vec<oneshot::Sender<()>>>,
    requests: Mutex<Vec<(String, RunContext)>>,
    tracers: AtomicUsize,
    synchronous_meta: AtomicUsize,
}

struct Pending<'a>(&'a AtomicUsize);
impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[async_trait]
impl Resolver for Peer {
    fn issue(&self, request: Request) -> Result<(Representation, CacheStatus), Error> {
        assert_eq!(request.verb, Verb::Meta);
        self.synchronous_meta.fetch_add(1, Ordering::SeqCst);
        let bytes = serde_json::to_vec(&Description::new("thing").verb(Verb::Source)).unwrap();
        Ok((
            Representation::new(ReprType::new("application/json"), bytes),
            CacheStatus::Uncacheable,
        ))
    }

    async fn issue_as_async_in_run(
        &self,
        request: Request,
        _: &Capability,
        run: &RunContext,
    ) -> Result<(Representation, CacheStatus), Error> {
        self.requests
            .lock()
            .unwrap()
            .push((request.target.to_string(), *run));
        let (send, receive) = oneshot::channel();
        self.releases.lock().unwrap().push(send);
        self.pending.fetch_add(1, Ordering::SeqCst);
        let _pending = Pending(&self.pending);
        receive
            .await
            .map_err(|_| Error::Endpoint("canceled".into()))?;
        Ok((
            Representation::new(ReprType::new("text/plain"), b"ok".to_vec()),
            CacheStatus::Uncacheable,
        ))
    }

    fn is_cached(&self, _: &Request, _: &Capability) -> bool {
        false
    }
    fn entries(&self) -> Option<Vec<SpaceEntry>> {
        None
    }
    fn set_tracer(&self, _: Arc<dyn ikigai_core::Tracer>) {
        self.tracers.fetch_add(1, Ordering::SeqCst);
    }
    fn clear_tracer(&self) {
        self.tracers.fetch_sub(1, Ordering::SeqCst);
    }
}

#[test]
fn forwards_park_and_dropping_one_releases_its_slot() {
    let peer = Arc::new(Peer {
        pending: AtomicUsize::new(0),
        releases: Mutex::new(Vec::new()),
        requests: Mutex::new(Vec::new()),
        tracers: AtomicUsize::new(0),
        synchronous_meta: AtomicUsize::new(0),
    });
    // The additional Arc exercises Resolver's Arc delegation as well as the mount.
    let mount = MountedRemote::new(Arc::new(peer.clone()), "urn:remote:", "test://peer")
        .call_deadline(std::time::Duration::from_secs(5))
        .forwards_per_request(2);
    let kernel = Kernel::new(Arc::new(mount));
    let cap = Capability::root();
    let request = |name: &str| {
        Request::new(
            Verb::Source,
            Iri::parse(format!("urn:remote:{name}")).unwrap(),
        )
    };
    let mut first = Box::pin(kernel.issue(request("one"), &cap));
    let mut second = Box::pin(kernel.issue(request("one"), &cap));
    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(first.as_mut().poll(&mut cx), Poll::Pending));
    // A cold mount still performs a synchronous Meta before the async forward.
    assert_eq!(peer.synchronous_meta.load(Ordering::SeqCst), 1);
    assert!(matches!(second.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(peer.pending.load(Ordering::SeqCst), 2);
    drop(first);
    assert_eq!(peer.pending.load(Ordering::SeqCst), 1);
    let mut third = Box::pin(kernel.issue(request("one"), &cap));
    assert!(matches!(third.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(peer.pending.load(Ordering::SeqCst), 2);
    drop(third);
    assert_eq!(peer.pending.load(Ordering::SeqCst), 1);
    let mut releases = peer.releases.lock().unwrap();
    assert!(releases[0].is_canceled());
    assert!(releases.pop().unwrap().is_canceled());
    releases.pop().unwrap().send(()).unwrap();
    drop(releases);
    match second.as_mut().poll(&mut cx) {
        Poll::Ready(Ok(answer)) => assert_eq!(answer.bytes, b"ok"),
        other => panic!("second forward did not complete: {other:?}"),
    }
    assert_eq!(peer.pending.load(Ordering::SeqCst), 0);
    let requests = peer.requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .map(|(target, _)| target.as_str())
            .collect::<Vec<_>>(),
        ["urn:one", "urn:one", "urn:one"]
    );
    assert!(requests
        .iter()
        .all(|(_, run)| run.time_left == Some(std::time::Duration::from_secs(5))));
}

#[test]
fn canceling_a_traced_forward_clears_its_transport_tracer() {
    let peer = Arc::new(Peer {
        pending: AtomicUsize::new(0),
        releases: Mutex::new(Vec::new()),
        requests: Mutex::new(Vec::new()),
        tracers: AtomicUsize::new(0),
        synchronous_meta: AtomicUsize::new(0),
    });
    let kernel = Kernel::new(Arc::new(MountedRemote::new(
        peer.clone(),
        "urn:remote:",
        "test://peer",
    )));
    kernel.set_tracer(Arc::new(ikigai_resolve::SpanCollector::default()));
    let cap = Capability::root();
    let request = Request::new(Verb::Source, Iri::parse("urn:remote:thing").unwrap());
    let mut future = Box::pin(kernel.issue(request, &cap));
    let waker = noop_waker();
    assert!(matches!(
        future.as_mut().poll(&mut Context::from_waker(&waker)),
        Poll::Pending
    ));
    assert_eq!(peer.tracers.load(Ordering::SeqCst), 1);
    drop(future);
    assert_eq!(peer.tracers.load(Ordering::SeqCst), 0);
    assert_eq!(peer.pending.load(Ordering::SeqCst), 0);
}

// The synchronous and asynchronous transports use one set of mount rules.
struct ParityPeer {
    asynchronous: bool,
    calls: Mutex<Vec<(String, bool, RunContext)>>,
}

impl ParityPeer {
    fn answer(
        &self,
        request: Request,
        capability: &Capability,
        run: &RunContext,
    ) -> Result<(Representation, CacheStatus), Error> {
        self.calls
            .lock()
            .unwrap()
            .push((request.target.to_string(), capability.is_root(), *run));
        if !capability.is_root() {
            return Err(Error::Denied("peer refuses narrowed capability".into()));
        }
        if request.target.as_str() == "urn:missing" {
            return Err(Error::Unresolved(Iri::parse("urn:missing").unwrap()));
        }
        Ok((
            Representation::new(ReprType::new("text/plain"), b"same".to_vec()).cacheable(),
            CacheStatus::Miss,
        ))
    }
}

#[async_trait]
impl Resolver for ParityPeer {
    fn issue(&self, request: Request) -> Result<(Representation, CacheStatus), Error> {
        assert_eq!(request.verb, Verb::Meta);
        let description = Description::new("thing").verb(Verb::Source);
        Ok((
            Representation::new(
                ReprType::new("application/json"),
                serde_json::to_vec(&description).unwrap(),
            ),
            CacheStatus::Uncacheable,
        ))
    }
    fn issue_as_in_run(
        &self,
        request: Request,
        capability: &Capability,
        run: &RunContext,
    ) -> Result<(Representation, CacheStatus), Error> {
        if request.verb == Verb::Meta {
            return self.issue(request);
        }
        assert!(!self.asynchronous, "async transport called synchronously");
        self.answer(request, capability, run)
    }
    async fn issue_as_async_in_run(
        &self,
        request: Request,
        capability: &Capability,
        run: &RunContext,
    ) -> Result<(Representation, CacheStatus), Error> {
        if self.asynchronous {
            self.answer(request, capability, run)
        } else {
            self.issue_as_in_run(request, capability, run)
        }
    }
    fn is_cached(&self, _: &Request, _: &Capability) -> bool {
        false
    }
    fn entries(&self) -> Option<Vec<SpaceEntry>> {
        Some(vec![SpaceEntry::new("urn:thing", "thing")])
    }
}

#[test]
fn same_mount_cases_for_sync_and_async_forwards() {
    use futures::executor::block_on;
    use ikigai_core::Space;
    for asynchronous in [false, true] {
        let peer = Arc::new(ParityPeer {
            asynchronous,
            calls: Mutex::new(Vec::new()),
        });
        let mount = Arc::new(
            MountedRemote::new(peer.clone(), "urn:remote:", "test://peer")
                .call_deadline(std::time::Duration::from_secs(5)),
        );
        let rows = mount.entries().unwrap();
        assert_eq!(rows[0].pattern, "urn:remote:thing");
        assert_eq!(rows[0].origin.as_deref(), Some("test://peer"));
        let kernel = Kernel::new(mount);
        let request = |name: &str| Request::new(Verb::Source, Iri::parse(name).unwrap());
        let root = Capability::root();
        let good = request("urn:remote:thing");
        for _ in 0..2 {
            assert_eq!(
                block_on(kernel.issue(good.clone(), &root)).unwrap().bytes,
                b"same"
            );
            assert!(
                !kernel.is_cached(&good, &root),
                "a remote result is held here uncacheably"
            );
        }
        assert!(matches!(
            block_on(kernel.issue(request("urn:remote:missing"), &root)),
            Err(Error::Unresolved(_))
        ));
        let restricted = Capability::scoped(["urn:cap:limited"]);
        assert!(matches!(
            block_on(kernel.issue(good.clone(), &restricted)),
            Err(Error::Denied(_))
        ));
        assert!(matches!(
            block_on(kernel.issue(request("urn:outside"), &root)),
            Err(Error::Unresolved(_))
        ));
        let pinned = ikigai_core::Scope::empty().with_named_at(
            Iri::parse("urn:context:time").unwrap(),
            Arc::new(ikigai_core::EndpointSpace::new()),
            Arc::new(ikigai_core::FixedClock::at(1000)),
        );
        assert!(matches!(
            block_on(kernel.issue_in(good, &root, pinned)),
            Err(Error::Unsupported { .. })
        ));
        let calls = peer.calls.lock().unwrap();
        assert_eq!(calls.len(), 4);
        assert_eq!(
            calls
                .iter()
                .map(|(target, root, _)| (target.as_str(), *root))
                .collect::<Vec<_>>(),
            [
                ("urn:thing", true),
                ("urn:thing", true),
                ("urn:missing", true),
                ("urn:thing", false)
            ]
        );
        assert!(calls
            .iter()
            .all(|(_, _, run)| run.time_left == Some(std::time::Duration::from_secs(5))));
    }
}
