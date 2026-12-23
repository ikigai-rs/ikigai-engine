//! `urn:plan:eval`, `urn:plan:validate` and `urn:plan:requires` over the CMS link-check
//! plans — the fixtures that pin the process vocabulary.
//!
//! Reader-only, like the round trip: without `plan-reader` there is no plan space.
#![cfg(feature = "plan-reader")]

//! The fixtures under `tests/fixtures/` are VERBATIM copies of
//! `ikigai-core/crates/ikigai-vocab/tests/fixtures/plan-linkcheck*.ttl` as published in
//! ikigai-vocab 0.1.87. They name resources that do not exist yet (`urn:http:reachable`,
//! `urn:cms:policy:*`, a plan-driven `urn:cms:linkstatus` Sink …), so this file binds a
//! recording stub at each one — what is under test is the RUNNER, and the transcript of
//! what every stub was asked is the evidence that two runs were the same run.
//!
//! The bar, from the brief (ledger #956):
//!
//! * each fixture runs through `urn:plan:eval` with the same result, and the same requests,
//!   as the REPL's `execute` — one runner, two hosts;
//! * validation refuses a malformed plan: two feeds (the shapes catch it) and a cycle
//!   through an `ik:ref` (the shapes cannot; the reader does);
//! * `urn:plan:requires` derives the right scopes, and a run under a narrower capability is
//!   refused exactly where it said.

use std::sync::{Arc, Mutex};

use futures::executor::block_on;
use ikigai_core::{
    ArgRef, ArgSpec, Capability, ContentId, Description, EndpointSpace, Error, Exact, FnEndpoint,
    Invocation, Iri, Kernel, MetaRenderer, ReprType, Representation, Request, Verb,
};
use ikigai_engine::{Action, Engine};

const FIXTURES: [&str; 4] = [
    "plan-linkcheck",
    "plan-linkcheck-strict",
    "plan-linkcheck-repair",
    "plan-linkcheck-scoped",
];

fn fixture(name: &str) -> String {
    let path = format!("{}/tests/fixtures/{name}.ttl", env!("CARGO_MANIFEST_DIR"));
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"))
}

type Log = Arc<Mutex<Vec<String>>>;

/// What an endpoint saw: verb, target, and every argument by name, sorted — argument order
/// is not part of a request's identity.
fn entry(inv: &Invocation<'_>) -> String {
    let mut args: Vec<String> = inv
        .request
        .args
        .keys()
        .map(|name| match inv.inline_str(name) {
            Ok(value) => format!("{name}={value}"),
            Err(_) => format!("{name}=<non-inline>"),
        })
        .collect();
    args.sort();
    format!(
        "{:?} {} [{}]",
        inv.request.verb,
        inv.request.target.as_str(),
        args.join(" ")
    )
}

/// The engine reads contracts as `Meta as=application/json` and fails OPEN without them
/// (every value routed to `in`), so a routing test on a kernel without this proves nothing.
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

/// One world: a kernel, the transcript its stubs keep, and the plan `urn:t:plan` holds.
struct World {
    kernel: Arc<Kernel>,
    space: Arc<dyn ikigai_core::Space>,
    log: Log,
    plan: Arc<Mutex<String>>,
}

/// A recording stub. Its answer is cacheable when `cacheable` — the pure reads — so the
/// cacheability of a whole plan is visibly what its steps make it.
fn stub(
    tag: &'static str,
    log: &Log,
    description: Description,
    cacheable: bool,
    answer: impl Fn(&Invocation<'_>) -> String + Send + Sync + 'static,
) -> FnEndpoint {
    let log = Arc::clone(log);
    FnEndpoint::new(tag, move |inv: &Invocation<'_>| {
        log.lock().expect("log").push(entry(inv));
        let representation =
            Representation::new(ReprType::new("text/plain"), answer(inv).into_bytes());
        Ok(if cacheable {
            representation.cacheable()
        } else {
            representation
        })
    })
    .with_description(description)
}

fn arg(inv: &Invocation<'_>, name: &str) -> String {
    inv.inline_str(name).unwrap_or("").to_string()
}

fn input(name: &str) -> ArgSpec {
    ArgSpec::new(name).summary(format!("the {name}"))
}

fn world() -> World {
    let log: Log = Arc::default();
    let plan: Arc<Mutex<String>> = Arc::default();
    let reads = |name: &str| Description::new(name).verb(Verb::Source);

    let held = Arc::clone(&plan);
    let mut space = EndpointSpace::new()
        // The stored plan — what `execute urn:t:plan` reads. Not recorded: the transcript
        // holds only what the PLAN asked for.
        .bind(
            Exact::new("urn:t:plan"),
            FnEndpoint::new("plan-store", move |_: &Invocation<'_>| {
                Ok(Representation::new(
                    ReprType::new("text/turtle"),
                    held.lock().expect("plan").clone().into_bytes(),
                ))
            })
            .with_description(Description::new("plan-store").verb(Verb::Source)),
        )
        .bind(
            Exact::new("urn:cms:bookmarks"),
            stub(
                "bookmarks",
                &log,
                reads("bookmarks")
                    .input(input("root").optional())
                    .input(input("tag").optional())
                    .input(input("as").optional()),
                true,
                |inv| {
                    if arg(inv, "tag") == "research" {
                        "https://a.example/\nhttps://b.example/".to_string()
                    } else {
                        "https://a.example/\nhttps://b.example/\nhttps://c.example/".to_string()
                    }
                },
            ),
        )
        .bind(
            Exact::new("urn:http:reachable"),
            stub(
                "reachable",
                &log,
                reads("reachable")
                    .input(input("url"))
                    .input(input("ttl").optional())
                    .requires("urn:cap:net:*"),
                true,
                |inv| {
                    let url = arg(inv, "url");
                    let status = if url.contains("//b.") { 404 } else { 200 };
                    format!("{url} {status}")
                },
            ),
        )
        .bind(
            Exact::new("urn:text:wc"),
            stub(
                "wc",
                &log,
                reads("wc")
                    .input(input("in"))
                    .input(input("count").optional()),
                true,
                |inv| arg(inv, "in").lines().count().to_string(),
            ),
        )
        .bind(
            Exact::new("urn:wayback:latest"),
            stub(
                "wayback",
                &log,
                reads("wayback")
                    .input(input("in"))
                    .requires("urn:cap:net:*"),
                true,
                |inv| match arg(inv, "in") {
                    url if url.is_empty() => String::new(),
                    url => format!("https://web.archive.org/web/{url}"),
                },
            ),
        );
    // The vocabulary's fork fixtures (ledger #32): `urn:demo:a` is a list of three items
    // and the store one line, whatever they are fed; the rest say what they were fed.
    space = space
        .bind(
            Exact::new("urn:demo:a"),
            stub(
                "demo",
                &log,
                reads("demo").input(input("in").optional()),
                true,
                |_| "one\ntwo\nthree".to_string(),
            ),
        )
        .bind(
            Exact::new("urn:demo:store"),
            stub("demo", &log, reads("demo"), true, |_| "stored".to_string()),
        );
    for name in ["b", "c", "d"] {
        space = space.bind(
            Exact::new(format!("urn:demo:{name}")),
            stub(
                "demo",
                &log,
                reads("demo").input(input("in").optional()),
                true,
                move |inv| format!("{name}({})", arg(inv, "in")),
            ),
        );
    }
    space = space.bind(
        Exact::new("urn:demo:delete"),
        stub(
            "delete",
            &log,
            Description::new("delete")
                .verb(Verb::Delete)
                .input(input("content").optional()),
            false,
            |_| "deleted".to_string(),
        ),
    );
    // The three decision tables: a verdict per checked line, and a filter.
    for (name, verdict) in [("strict", "gone"), ("lenient", "review")] {
        space = space.bind(
            Exact::new(format!("urn:cms:policy:{name}")),
            stub(
                "policy",
                &log,
                reads("policy").input(input("in")),
                true,
                move |inv| {
                    let line = arg(inv, "in");
                    let url = line.split(' ').next().unwrap_or("").to_string();
                    if line.ends_with(" 404") {
                        format!("{url} {verdict}")
                    } else {
                        format!("{url} keep")
                    }
                },
            ),
        );
    }
    space = space.bind(
        Exact::new("urn:cms:policy:only-gone"),
        stub(
            "only-gone",
            &log,
            reads("only-gone").input(input("in")),
            true,
            |inv| {
                let line = arg(inv, "in");
                match line.strip_suffix(" review").or(line.strip_suffix(" gone")) {
                    Some(url) => url.to_string(),
                    None => String::new(),
                }
            },
        ),
    );
    for name in ["link-remove", "link-replace"] {
        space = space.bind(
            Exact::new(format!("urn:cms:{name}")),
            stub(
                "sink",
                &log,
                Description::new(name)
                    .verb(Verb::Sink)
                    .input(input("content"))
                    .requires("urn:cap:fs:write:*"),
                false,
                |inv| format!("stored {} lines", arg(inv, "content").lines().count()),
            ),
        );
    }
    // The status store: a Sink that keeps what it is given and a Source that reads it back
    // in two faces. ⚠ `in` is declared because the fixture's fork branches are FED the
    // sink's receipt (`@stored | ( … )`), and the runner routes a fed value exactly as the
    // text face does — to the one unnamed by-value input, which must exist. The fixture's
    // comment says the branches ignore it; this stub does.
    let status: Arc<Mutex<String>> = Arc::default();
    let kept = Arc::clone(&status);
    space = space.bind(
        Exact::new("urn:cms:linkstatus"),
        stub(
            "linkstatus",
            &log,
            Description::new("linkstatus")
                .verb(Verb::Sink)
                .verb(Verb::Source)
                .input(input("in").summary("ignored: a fork branch's fed receipt"))
                .input(input("content").optional())
                .input(input("checked").optional())
                .input(input("as").optional()),
            false,
            move |inv| match inv.request.verb {
                Verb::Sink => {
                    *kept.lock().expect("status") =
                        format!("{} checked: {}", arg(inv, "checked"), arg(inv, "content"));
                    "stored".to_string()
                }
                _ => format!("[{}] {}", arg(inv, "as"), kept.lock().expect("status")),
            },
        ),
    );

    let space: Arc<dyn ikigai_core::Space> = Arc::new(ikigai_core::Fallback::new(vec![
        Arc::new(space) as Arc<dyn ikigai_core::Space>,
        Arc::new(ikigai_shacl::space()),
        Arc::new(ikigai_engine::plan_space::space()),
    ]));
    let kernel = Kernel::with_meta_renderer(Arc::clone(&space), Arc::new(JsonRenderer));
    World {
        kernel: Arc::new(kernel),
        space,
        log,
        plan,
    }
}

impl World {
    fn drain(&self) -> Vec<String> {
        std::mem::take(&mut *self.log.lock().expect("log"))
    }

    /// The REPL's `execute` over the plan stored at `urn:t:plan`, under `capability`.
    fn run(&self, plan: &str, capability: Capability) -> Result<String, String> {
        *self.plan.lock().expect("plan") = plan.to_string();
        let engine = Engine::with_identity(Arc::clone(&self.kernel), capability);
        output(engine.eval("execute urn:t:plan"))
    }

    /// `urn:plan:eval` as a SUB-REQUEST would issue it — what `ikigai-script` does.
    fn eval(
        &self,
        plan: &str,
        args: &[(&str, &str)],
        capability: &Capability,
    ) -> ikigai_core::Result<Representation> {
        self.issue("urn:plan:eval", plan, args, capability)
    }

    fn issue(
        &self,
        target: &str,
        plan: &str,
        args: &[(&str, &str)],
        capability: &Capability,
    ) -> ikigai_core::Result<Representation> {
        let mut request = Request::new(Verb::Source, Iri::parse(target).expect("IRI"))
            .with_arg("in", ArgRef::Inline(plan.as_bytes().to_vec()));
        for (name, value) in args {
            request = request.with_arg(*name, ArgRef::Inline(value.as_bytes().to_vec()));
        }
        block_on(self.kernel.issue(request, capability))
    }

    fn text(&self, target: &str, plan: &str, args: &[(&str, &str)]) -> String {
        let answer = self
            .issue(target, plan, args, &Capability::root())
            .unwrap_or_else(|e| panic!("{target}: {e}"));
        String::from_utf8(answer.bytes).expect("text")
    }
}

fn output(action: Action) -> Result<String, String> {
    match action {
        Action::Output(entry) => entry.result,
        _ => Err("expected output".to_string()),
    }
}

/// A stored plan and a text endpoint, with real metadata routing and plan validation.
fn shout_engine() -> Engine {
    let space = EndpointSpace::new()
        .bind(
            Exact::new("urn:file:shout.ttl"),
            FnEndpoint::new("shout-plan", |_: &Invocation<'_>| {
                Ok(Representation::new(
                    ReprType::new("text/turtle"),
                    include_bytes!("fixtures/plan-shout.ttl").to_vec(),
                ))
            })
            .with_description(Description::new("shout-plan").verb(Verb::Source)),
        )
        .bind(
            Exact::new("urn:text:upper"),
            FnEndpoint::new("upper", |inv: &Invocation<'_>| {
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    inv.inline_str("in")?.to_uppercase().into_bytes(),
                ))
            })
            .with_description(
                Description::new("upper")
                    .verb(Verb::Source)
                    .input(input("in"))
                    .output("text/plain"),
            ),
        );
    Engine::new(Arc::new(Kernel::with_meta_renderer(
        Arc::new(ikigai_core::Fallback::new(vec![
            Arc::new(space),
            Arc::new(ikigai_shacl::space()),
            Arc::new(ikigai_engine::plan_space::space()),
        ])),
        Arc::new(JsonRenderer),
    )))
}

#[test]
fn piped_eval_passes_named_parameters_to_the_plan() {
    let engine = shout_engine();
    assert_eq!(
        output(engine.eval("source urn:file:shout.ttl | urn:plan:eval who=brian")),
        Ok("BRIAN".to_string()),
    );
}

#[test]
fn piped_eval_refuses_parameters_the_plan_does_not_declare() {
    let engine = shout_engine();
    let error = output(engine.eval("source urn:file:shout.ttl | urn:plan:eval nobody=x"))
        .expect_err("undeclared parameter must be refused");
    assert!(
        error.contains("<urn:plan:shout> declares no parameter `nobody` (it declares who)"),
        "{error}",
    );
}

/// ledger #2485 (closing #2483): `execute <plan> key=value` passes `key=value` to the plan's
/// declared parameter, as `urn:plan:eval` does, instead of sending it to the resource that
/// holds the plan.
#[test]
fn execute_passes_named_parameters_to_a_stored_plan() {
    let engine = shout_engine();
    assert_eq!(
        output(engine.eval("execute urn:file:shout.ttl who=brian")),
        Ok("BRIAN".to_string()),
    );
}

/// ledger #2485: a parameter the plan does not declare is refused by name, as
/// `urn:plan:eval` refuses it.
#[test]
fn execute_refuses_parameters_the_plan_does_not_declare() {
    let engine = shout_engine();
    let error = output(engine.eval("execute urn:file:shout.ttl nobody=x"))
        .expect_err("undeclared parameter must be refused");
    assert!(
        error.contains("<urn:plan:shout> declares no parameter `nobody` (it declares who)"),
        "{error}",
    );
}

/// ledger #2508: `in=<iri>` hands plan-eval the plan by reference, and the plan's parameter
/// still arrives by name.
#[test]
fn eval_reads_a_plan_named_by_reference() {
    let engine = shout_engine();
    assert_eq!(
        output(engine.eval("source urn:plan:eval in=<urn:file:shout.ttl> who=world")),
        Ok("WORLD".to_string()),
    );
}

/// ledger #2508: quoted, the same text is the plan itself, inline — not a reference.
#[test]
fn eval_takes_a_quoted_reference_as_inline_text() {
    let engine = shout_engine();
    let error = output(engine.eval("source urn:plan:eval in=\"<urn:file:shout.ttl>\" who=world"))
        .expect_err("`<urn:file:shout.ttl>` is not a plan");
    assert!(error.contains("the plan is not valid Turtle"), "{error}");
}

// --- one runner, two hosts -----------------------------------------------------------

#[test]
fn every_fixture_runs_the_same_through_eval_as_through_run() {
    for name in FIXTURES {
        let plan = fixture(name);

        let repl = world();
        let by_run = repl
            .run(&plan, Capability::root())
            .unwrap_or_else(|e| panic!("{name} through `execute`: {e}"));
        let run_transcript = repl.drain();
        assert!(
            run_transcript.len() > 3,
            "{name}: the run issued {run_transcript:?}, which proves nothing"
        );

        let resource = world();
        let by_eval = resource
            .eval(&plan, &[], &Capability::root())
            .unwrap_or_else(|e| panic!("{name} through urn:plan:eval: {e}"));
        assert_eq!(
            run_transcript,
            resource.drain(),
            "{name}: urn:plan:eval issued different requests than `execute`"
        );
        assert_eq!(
            by_run,
            String::from_utf8(by_eval.bytes).expect("text"),
            "{name}: urn:plan:eval answered differently than `execute`"
        );
    }
}

#[test]
fn a_plan_piped_from_a_resource_into_eval_runs_like_run() {
    // The text face can reach the resource too: `in` is the sole required input, so a
    // piped plan lands there — the engine's pipeline rule, held by the description.
    let plan = fixture("plan-linkcheck-strict");
    let repl = world();
    let by_run = repl.run(&plan, Capability::root()).expect("run");
    let run_transcript = repl.drain();

    let piped = world();
    *piped.plan.lock().expect("plan") = plan;
    let engine = Engine::new(Arc::clone(&piped.kernel));
    let by_pipe = output(engine.eval("source urn:t:plan | urn:plan:eval")).expect("pipe");
    assert_eq!(by_run, by_pipe);
    assert_eq!(run_transcript, piped.drain());
}

#[test]
fn the_strict_plan_answers_with_its_sink_receipt() {
    // What the runner actually did, spelled out once, so the equivalence test above is not
    // two runs agreeing on nothing.
    let w = world();
    let answer = w.text("urn:plan:eval", &fixture("plan-linkcheck-strict"), &[]);
    assert_eq!(answer, "stored 3 lines");
    let transcript = w.drain();
    assert_eq!(
        transcript.first().map(String::as_str),
        Some("Source urn:cms:bookmarks [as=text/uri-list root=urn:cms:graph]"),
        "the `root` parameter took its default: {transcript:#?}"
    );
    assert!(
        transcript
            .contains(&"Source urn:http:reachable [ttl=604800 url=https://b.example/]".to_string()),
        "{transcript:#?}"
    );
    assert_eq!(
        transcript.last().map(String::as_str),
        Some(
            "Sink urn:cms:link-remove [content=https://a.example/ keep\nhttps://b.example/ \
             gone\nhttps://c.example/ keep]"
        ),
        "{transcript:#?}"
    );
}

#[test]
fn parameters_are_arguments_by_name_and_strangers_are_refused() {
    let w = world();
    let plan = fixture("plan-linkcheck-scoped");
    w.eval(&plan, &[("ttl", "5")], &Capability::root())
        .expect("ttl supplied");
    let transcript = w.drain();
    assert!(
        transcript
            .iter()
            .any(|line| line.starts_with("Source urn:http:reachable [ttl=5 ")),
        "the supplied ttl replaced the default 86400: {transcript:#?}"
    );
    match w.eval(&plan, &[("bogus", "1")], &Capability::root()) {
        Err(Error::InvalidArgument { name, detail }) => {
            assert_eq!(name, "bogus");
            assert!(detail.contains("declares no parameter"), "{detail}");
        }
        other => panic!("expected InvalidArgument(bogus), got {other:?}"),
    }
}

#[test]
fn a_pure_plan_is_cached_and_a_writing_one_is_not() {
    // Every step is a recorded sub-request, so the answer is exactly as cacheable as its
    // least cacheable step: four cacheable reads cache; a Sink's volatile receipt does not.
    let pure = r#"
@prefix ik: <https://ikigai-rs.dev/ns#> .
<urn:plan:pure> a ik:Process ;
    ik:step <urn:plan:pure:step:1> , <urn:plan:pure:step:2> ;
    ik:result <urn:plan:pure:step:2> .
<urn:plan:pure:step:1> a ik:Step ; ik:verb "Source" ; ik:resolves <urn:cms:bookmarks> .
<urn:plan:pure:step:2> a ik:Step ; ik:verb "Source" ; ik:resolves <urn:text:wc> ;
    ik:pipeFrom <urn:plan:pure:step:1> .
"#;
    let w = world();
    assert_eq!(w.text("urn:plan:eval", pure, &[]), "3");
    assert_eq!(w.drain().len(), 2, "first evaluation runs both steps");
    assert_eq!(w.text("urn:plan:eval", pure, &[]), "3");
    assert!(w.drain().is_empty(), "a pure plan is served from the cache");

    let writes = fixture("plan-linkcheck-strict");
    w.eval(&writes, &[], &Capability::root()).expect("first");
    w.drain();
    w.eval(&writes, &[], &Capability::root()).expect("second");
    assert!(
        w.drain().iter().any(|line| line.starts_with("Sink ")),
        "a plan that writes runs again"
    );
}

#[test]
fn eval_refuses_unreadable_faces_before_running_the_plan() {
    let w = world();
    let request = Request::new(Verb::Source, Iri::parse("urn:plan:eval").unwrap()).with_arg(
        "in",
        ArgRef::Inline(fixture("plan-linkcheck-strict").into_bytes()),
    );
    for (arg, reason) in [
        (ArgRef::Inline(vec![0xff]), "UTF-8"),
        (ArgRef::Content(ContentId::of(b"text/plain")), "inline"),
    ] {
        let error = block_on(
            w.kernel
                .issue(request.clone().with_arg("as", arg), &Capability::root()),
        )
        .expect_err("an unreadable face must not select the default");
        assert!(
            matches!(&error, Error::InvalidArgument { name, detail }
                if name == "as" && detail.contains(reason)),
            "{error}"
        );
        assert!(w.drain().is_empty(), "the plan must not run");
    }
}

#[test]
fn report_endpoints_default_to_plain_text_without_a_face() {
    let w = world();
    let plan = fixture("plan-linkcheck-strict");
    for endpoint in ["urn:plan:validate", "urn:plan:requires"] {
        let report = w.issue(endpoint, &plan, &[], &Capability::root()).unwrap();
        assert_eq!(report.repr_type.media_type, "text/plain", "{endpoint}");
    }
}

#[test]
fn as_names_the_face_and_an_unreachable_one_is_refused() {
    let w = world();
    let plan = fixture("plan-linkcheck-strict");
    let same = w
        .eval(&plan, &[("as", "text/plain")], &Capability::root())
        .expect("text/plain is what it served");
    assert_eq!(same.repr_type.media_type, "text/plain");
    match w.eval(
        &plan,
        &[("as", "application/x-nothing")],
        &Capability::root(),
    ) {
        Err(Error::InvalidArgument { name, .. }) => assert_eq!(name, "as"),
        other => panic!("expected InvalidArgument(as), got {other:?}"),
    }
}

#[test]
fn eval_media_type_agreement_ignores_case_and_allows_parameters() {
    let w = world();
    let plan = fixture("plan-linkcheck-strict");
    for face in ["TEXT/PLAIN", "Text/Plain; charset=utf-8"] {
        let same = w
            .eval(&plan, &[("as", face)], &Capability::root())
            .expect("the result already has the requested media type");
        assert_eq!(same.repr_type.media_type, "text/plain");
    }
}

#[test]
fn report_media_type_essence_ignores_case_and_parameters() {
    let w = world();
    let plan = fixture("plan-linkcheck-strict");
    for endpoint in ["urn:plan:validate", "urn:plan:requires"] {
        for (face, expected) in [
            ("TEXT/PLAIN", "text/plain"),
            ("Text/Turtle; charset=utf-8", "text/turtle"),
        ] {
            let report = w
                .issue(endpoint, &plan, &[("as", face)], &Capability::root())
                .expect("a report face is a case-insensitive media type essence");
            assert_eq!(report.repr_type.media_type, expected);
        }
    }
}

// --- validation ----------------------------------------------------------------------

/// A step fed two ways — the shapes catch this one.
const TWO_FEEDS: &str = r#"
@prefix ik: <https://ikigai-rs.dev/ns#> .
<urn:plan:two> a ik:Process ;
    ik:step <urn:plan:two:step:1> , <urn:plan:two:step:2> ;
    ik:result <urn:plan:two:step:2> .
<urn:plan:two:step:1> a ik:Step ; ik:verb "Source" ; ik:resolves <urn:cms:bookmarks> .
<urn:plan:two:step:2> a ik:Step ; ik:verb "Source" ; ik:resolves <urn:text:wc> ;
    ik:pipeFrom <urn:plan:two:step:1> ; ik:mapOver <urn:plan:two:step:1> .
"#;

/// A cycle closed only through names — the hop the shapes cannot take.
const REF_CYCLE: &str = r#"
@prefix ik: <https://ikigai-rs.dev/ns#> .
<urn:plan:loop> a ik:Process ;
    ik:step <urn:plan:loop:step:1> , <urn:plan:loop:step:2> ;
    ik:result <urn:plan:loop:step:2> .
<urn:plan:loop:step:1> a ik:Step ; ik:verb "Source" ; ik:resolves <urn:text:wc> ;
    ik:binds "a" ; ik:argument <urn:plan:loop:step:1:arg:in> .
<urn:plan:loop:step:1:arg:in> a ik:Argument ; ik:inputName "in" ; ik:ref <urn:plan:loop:var:b> .
<urn:plan:loop:step:2> a ik:Step ; ik:verb "Source" ; ik:resolves <urn:text:wc> ;
    ik:binds "b" ; ik:argument <urn:plan:loop:step:2:arg:in> .
<urn:plan:loop:step:2:arg:in> a ik:Argument ; ik:inputName "in" ; ik:ref <urn:plan:loop:var:a> .
"#;

#[test]
fn every_fixture_validates() {
    let w = world();
    for name in FIXTURES {
        let report = w.text("urn:plan:validate", &fixture(name), &[]);
        assert!(report.contains(" conforms:"), "{name}: {report}");
    }
}

#[test]
fn two_feeds_are_refused_by_the_shapes_before_anything_runs() {
    let w = world();
    match w.eval(TWO_FEEDS, &[], &Capability::root()) {
        Err(Error::InvalidArgument { name, detail }) => {
            assert_eq!(name, "in");
            assert!(
                detail.contains("urn:ikigai:shape:"),
                "names the shape: {detail}"
            );
        }
        other => panic!("expected InvalidArgument(in), got {other:?}"),
    }
    assert!(w.drain().is_empty(), "a refused plan runs nothing");
    let report = w.text("urn:plan:validate", TWO_FEEDS, &[]);
    assert!(report.contains("does not conform"), "{report}");
}

#[test]
fn a_cycle_through_a_reference_is_refused_though_the_shapes_pass_it() {
    let w = world();
    let report = w.text("urn:plan:validate", REF_CYCLE, &[]);
    assert!(report.contains("urn:ikigai:plan:check:acyclic"), "{report}");
    // The shapes alone pass it — which is exactly why the reader's check is there.
    let outcome = ikigai_shacl::validate_outcome(REF_CYCLE, ikigai_vocab::SHAPES).expect("shacl");
    assert!(
        outcome.conforms,
        "the shapes cannot see a cycle through a name"
    );

    let graph = w.text("urn:plan:validate", REF_CYCLE, &[("as", "text/turtle")]);
    assert!(graph.contains("urn:ikigai:plan:check:acyclic"), "{graph}");
    assert!(
        oxttl::TurtleParser::new()
            .for_slice(graph.as_bytes())
            .all(|triple| triple.is_ok()),
        "the report face is a graph: {graph}"
    );
    assert!(graph.contains("false"), "sh:conforms is corrected: {graph}");

    match w.eval(REF_CYCLE, &[], &Capability::root()) {
        Err(Error::InvalidArgument { name, detail }) => {
            assert_eq!(name, "in");
            assert!(detail.contains("urn:ikigai:plan:check:acyclic"), "{detail}");
        }
        other => panic!("expected InvalidArgument(in), got {other:?}"),
    }
    assert!(w.drain().is_empty(), "a refused plan runs nothing");
}

#[test]
fn not_turtle_is_a_bad_argument() {
    let w = world();
    match w.eval("this is not < turtle", &[], &Capability::root()) {
        Err(Error::InvalidArgument { name, detail }) => {
            assert_eq!(name, "in");
            assert!(detail.contains("not valid Turtle"), "{detail}");
        }
        other => panic!("expected InvalidArgument(in), got {other:?}"),
    }
}

// --- derived authority -----------------------------------------------------------------

#[test]
fn requires_is_derived_from_the_steps_not_read_from_the_plan() {
    let w = world();
    // The strict fixture CLAIMS `urn:cap:net:*` and `urn:cap:fs:write:*`; the derivation
    // agrees, from the stubs' contracts alone.
    let report = w.text("urn:plan:requires", &fixture("plan-linkcheck-strict"), &[]);
    assert!(
        report.starts_with(
            "<urn:plan:linkcheck-strict> requires urn:cap:fs:write:*, urn:cap:net:*\n"
        ),
        "{report}"
    );
    assert!(
        report.contains("this capability holds all of it"),
        "{report}"
    );

    let graph = w.text(
        "urn:plan:requires",
        &fixture("plan-linkcheck-strict"),
        &[("as", "text/turtle")],
    );
    assert!(
        graph.contains("ik:requires <urn:cap:fs:write:*> , <urn:cap:net:*>"),
        "{graph}"
    );
    assert!(
        graph.contains("<urn:ikigai:plan:requires:outcome:complete>"),
        "{graph}"
    );
    // The scoped fixture writes nothing but its status Sink, which declares nothing.
    let scoped = w.text("urn:plan:requires", &fixture("plan-linkcheck-scoped"), &[]);
    assert!(
        scoped.starts_with("<urn:plan:linkcheck-scoped> requires urn:cap:net:*\n"),
        "{scoped}"
    );
    assert!(
        w.drain().is_empty(),
        "deriving a requirement invokes nothing"
    );
}

#[test]
fn a_target_that_resolves_nowhere_is_reported_not_guessed() {
    let plan = r#"
@prefix ik: <https://ikigai-rs.dev/ns#> .
<urn:plan:gap> a ik:Process ;
    ik:step <urn:plan:gap:step:1> , <urn:plan:gap:step:2> ;
    ik:result <urn:plan:gap:step:2> .
<urn:plan:gap:step:1> a ik:Step ; ik:verb "Source" ; ik:resolves <urn:cms:bookmarks> .
<urn:plan:gap:step:2> a ik:Step ; ik:verb "Source" ; ik:resolves <urn:t:nowhere> ;
    ik:pipeFrom <urn:plan:gap:step:1> .
"#;
    let w = world();
    let report = w.text("urn:plan:requires", plan, &[]);
    assert!(report.contains("AT LEAST nothing — incomplete"), "{report}");
    assert!(report.contains("UNRESOLVED <urn:t:nowhere>"), "{report}");
    let graph = w.text("urn:plan:requires", plan, &[("as", "text/turtle")]);
    assert!(graph.contains("outcome:incomplete"), "{graph}");
    assert!(graph.contains("outcome:unresolved"), "{graph}");
    assert!(
        !graph.contains("<urn:plan:gap> a ik:Process ;\n    ik:outcome <urn:ikigai:plan:requires:outcome:incomplete> ;\n    ik:requires"),
        "no union is claimed for an incomplete plan: {graph}"
    );
}

/// The step `urn:plan:requires` says a capability lacks, read from its text face.
fn first_lacking_step(report: &str) -> String {
    report
        .lines()
        .find(|line| line.contains("LACKS"))
        .unwrap_or_else(|| panic!("no step lacks anything: {report}"))
        .split_whitespace()
        .nth(2)
        .expect("the step's target")
        .to_string()
}

#[test]
fn a_narrower_capability_is_refused_exactly_where_requires_said() {
    let plan = fixture("plan-linkcheck-strict");
    for (capability, expected) in [
        // No grants at all: the reachability check is the first step that needs one.
        (
            Capability::scoped(Vec::<String>::new()),
            "urn:http:reachable",
        ),
        // Some net grant, no write: everything runs up to the removal Sink.
        (
            Capability::scoped(["urn:cap:net:example.org"]),
            "urn:cms:link-remove",
        ),
    ] {
        let w = world();
        let asked = w
            .issue("urn:plan:requires", &plan, &[], &capability)
            .expect("requires answers under any capability");
        let report = String::from_utf8(asked.bytes).expect("text");
        assert_eq!(
            first_lacking_step(&report),
            format!("<{expected}>"),
            "{report}"
        );

        let refused = w.eval(&plan, &[], &capability).expect_err("refused");
        assert!(
            matches!(refused, Error::Denied(_)),
            "a step's typed denial reaches the caller typed: {refused:?}"
        );
        let transcript = w.drain();
        assert!(
            !transcript.iter().any(|line| line.contains(expected)),
            "the refused step was never entered: {transcript:#?}"
        );

        // The REPL's `execute` is refused at the same step: one runner.
        let repl = world();
        let err = repl
            .run(&plan, capability.clone())
            .expect_err("execute refused too");
        assert!(err.contains(expected) || err.contains("urn:cap:"), "{err}");
        assert_eq!(transcript, repl.drain(), "both stop at the same step");
    }
}

// Verbatim ikigai-vocab 0.2.8 fixtures from ikigai-core commit
// 7a0cd8fc658eb6988af24bf062b75840163ad1ba, crates/ikigai-vocab/tests/fixtures/.
const MAPPED_FORK: &str = include_str!("fixtures/plan-fork-mapped.ttl");
const FORK_BRANCH: &str = include_str!("fixtures/plan-fork-branch.ttl");
const FORK_BINDS: &str = include_str!("fixtures/plan-fork-binds.ttl");

const NESTED_FORK: &str = r#"
@prefix ik: <https://ikigai-rs.dev/ns#> .
<urn:plan:nested> a ik:Process ;
    ik:step <urn:plan:nested:step:1>, <urn:plan:nested:step:2> ;
    ik:result <urn:plan:nested:fork:1> .
<urn:plan:nested:fork:1> a ik:Fork ; ik:join "newline" .
<urn:plan:nested:fork:2> a ik:Fork ; ik:join "newline" ;
    ik:forkOf <urn:plan:nested:fork:1> ; ik:order 1 .
<urn:plan:nested:step:1> a ik:Step ; ik:verb "Source" ;
    ik:resolves <urn:demo:b> ; ik:forkOf <urn:plan:nested:fork:1> ; ik:order 2 .
<urn:plan:nested:step:2> a ik:Step ; ik:verb "Source" ;
    ik:resolves <urn:demo:c> ; ik:forkOf <urn:plan:nested:fork:2> ; ik:order 1 .
"#;

/// The fork properties ledger #2653 refused until the engine implemented them (#2654): each
/// plan validates (the shapes and the reader), and runs to the same answer, by the same
/// requests, through `execute`, `urn:plan:eval`, and a `bind` name. Returns that answer and the
/// transcript.
fn assert_fork_runs(plan: &str) -> (String, Vec<String>) {
    let w = world();
    let report = w.text("urn:plan:validate", plan, &[]);
    assert!(report.contains(" conforms:"), "{report}");
    assert!(w.drain().is_empty(), "validating runs nothing");
    let by_run = w.run(plan, Capability::root()).expect("execute");
    let transcript = w.drain();
    // Its own world, like `every_fixture_runs_the_same_through_eval_as_through_run`. The stubs
    // are cacheable, and from core 0.3.0 (ledger #2926) `execute`'s first stage and
    // `urn:plan:eval` share a cache entry, so on one kernel this run would issue nothing at all
    // and compare no requests.
    let resource = world();
    let by_eval = resource
        .eval(plan, &[], &Capability::root())
        .expect("urn:plan:eval");
    assert_eq!(
        transcript,
        resource.drain(),
        "urn:plan:eval issued different requests"
    );
    assert_eq!(by_run, String::from_utf8(by_eval.bytes).expect("text"));

    // A host persists `bind` in its names atom, then loads those rules into an alias.
    let names: Arc<Mutex<Vec<u8>>> = Arc::default();
    let held = Arc::clone(&names);
    let atom = FnEndpoint::new("names", move |inv: &Invocation<'_>| {
        if inv.request.verb == Verb::Sink {
            *held.lock().expect("names") = inv.inline_arg("content")?.to_vec();
        }
        Ok(Representation::new(
            ReprType::new("text/plain"),
            held.lock().expect("names").clone(),
        ))
    })
    .with_description(
        Description::new("names")
            .verb(Verb::Source)
            .verb(Verb::Sink)
            .input(input("content").optional()),
    );
    let space: Arc<dyn ikigai_core::Space> = Arc::new(ikigai_core::Fallback::new(vec![
        Arc::new(EndpointSpace::new().bind(Exact::new("urn:t:names"), atom)),
        Arc::clone(&w.space),
    ]));
    let engine = Engine::new(Kernel::with_meta_renderer(space, Arc::new(JsonRenderer)))
        .with_names_atom(Iri::parse("urn:t:names").expect("IRI"));
    output(engine.eval("bind urn:t:bound = source urn:plan:eval in=<urn:t:plan>"))
        .expect("bind plan");
    assert!(w.drain().is_empty(), "binding runs nothing");
    let text = String::from_utf8(names.lock().expect("names").clone()).expect("names text");
    let mut table = ikigai_core::AliasTable::new();
    for rule in ikigai_engine::names::parse_names(&text).expect("names rules") {
        table = table.with_rule(rule).expect("alias rule");
    }
    let alias = ikigai_core::Alias::new(Arc::new(table), Arc::new(EndpointSpace::new()));
    let live = Engine::new(Kernel::with_meta_renderer(
        Arc::new(ikigai_core::Fallback::new(vec![
            Arc::clone(&w.space),
            Arc::new(alias),
        ])),
        Arc::new(JsonRenderer),
    ));
    assert_eq!(
        output(live.eval("source urn:t:bound")).expect("bound plan"),
        by_run
    );
    assert_eq!(
        transcript,
        w.drain(),
        "bound name issued different requests"
    );
    (by_run, transcript)
}

#[test]
fn a_mapped_fork_runs_its_branches_once_per_item() {
    // `source urn:demo:a .. ( source urn:demo:b ; source urn:demo:c )`: `urn:demo:a` is
    // three items, and each item is fed to both branches, its own request each.
    let (answer, transcript) = assert_fork_runs(MAPPED_FORK);
    assert_eq!(answer, "b(one)\nc(one)\nb(two)\nc(two)\nb(three)\nc(three)");
    assert_eq!(
        transcript,
        [
            "Source urn:demo:a []",
            "Source urn:demo:b [in=one]",
            "Source urn:demo:c [in=one]",
            "Source urn:demo:b [in=two]",
            "Source urn:demo:c [in=two]",
            "Source urn:demo:b [in=three]",
            "Source urn:demo:c [in=three]",
        ]
    );
}

#[test]
fn a_fork_as_a_branch_takes_the_outer_forks_input() {
    // `source urn:demo:a | ( ( source urn:demo:b ; source urn:demo:c ) ; source urn:demo:d )`.
    let whole = "one\ntwo\nthree";
    let (answer, transcript) = assert_fork_runs(FORK_BRANCH);
    assert_eq!(answer, format!("b({whole})\nc({whole})\nd({whole})"));
    assert_eq!(transcript.len(), 4, "{transcript:?}");
    assert_eq!(transcript[0], "Source urn:demo:a []");
}

#[test]
fn a_fork_binds_its_join_and_a_later_step_cites_it() {
    // `report = @stored | ( source urn:demo:a ; source urn:demo:b )`, then
    // `source urn:text:wc in=@report`: the join is the three lines of `a` and one of `b`.
    let (answer, transcript) = assert_fork_runs(FORK_BINDS);
    assert_eq!(answer, "4");
    assert_eq!(
        transcript,
        [
            "Source urn:demo:store []",
            "Source urn:demo:a [in=stored]",
            "Source urn:demo:b [in=stored]",
            "Source urn:text:wc [in=one\ntwo\nthree\nb(stored)]",
        ]
    );
}

#[test]
fn a_fork_nested_in_a_fork_without_input_runs() {
    let (answer, _) = assert_fork_runs(NESTED_FORK);
    assert_eq!(answer, "c()\nb()");
}

#[test]
fn a_fork_binding_a_name_nothing_cites_runs() {
    // #2653's third refusal, now a plan: the fork binds `mapped`, and with no input of its
    // own its branches take none.
    let bound = MAPPED_FORK.replace(
        "ik:mapOver <urn:plan:fork-mapped:step:1>",
        "ik:binds \"mapped\"",
    );
    let (answer, transcript) = assert_fork_runs(&bound);
    assert_eq!(answer, "b()\nc()");
    assert!(
        !transcript
            .iter()
            .any(|request| request.contains("urn:demo:a")),
        "nothing reaches step 1 now: {transcript:?}"
    );
}

/// A name bound inside a mapped fork has one value per item, so a step outside the fork
/// citing it is refused before anything runs, by the reader, whom the validator reports.
#[test]
fn a_name_bound_inside_a_mapped_fork_is_not_cited_from_outside() {
    let plan = MAPPED_FORK
        .replace(
            "ik:resolves <urn:demo:b> ;",
            "ik:resolves <urn:demo:b> ; ik:binds \"inner\" ;",
        )
        .replace(
            "ik:result <urn:plan:fork-mapped:fork:1> .",
            "ik:result <urn:plan:fork-mapped:step:4> .\n\
             <urn:plan:fork-mapped:step:4> a ik:Step ; ik:verb \"Source\" ;\n\
             ik:resolves <urn:text:wc> ; ik:argument <urn:plan:fork-mapped:step:4:arg:in> .\n\
             <urn:plan:fork-mapped:step:4:arg:in> a ik:Argument ; ik:inputName \"in\" ;\n\
             ik:ref <urn:plan:fork-mapped:var:inner> .",
        )
        .replace(
            "<urn:plan:fork-mapped:step:3> ;",
            "<urn:plan:fork-mapped:step:3> , <urn:plan:fork-mapped:step:4> ;",
        );
    let w = world();
    let report = w.text("urn:plan:validate", &plan, &[]);
    assert!(report.contains("does not conform"), "{report}");
    assert!(report.contains("one value per item"), "{report}");
    match w.eval(&plan, &[], &Capability::root()) {
        Err(Error::InvalidArgument { name, detail }) => {
            assert_eq!(name, "in");
            assert!(detail.contains("one value per item"), "{detail}");
        }
        other => panic!("expected InvalidArgument(in), got {other:?}"),
    }
    assert!(w.drain().is_empty(), "a refused plan runs nothing");
}

fn disconnected_step(verb: &str) -> String {
    format!(
        r#"@prefix ik: <https://ikigai-rs.dev/ns#> .
<urn:plan:dead> a ik:Process ; ik:step <urn:plan:dead:step:1>, <urn:plan:dead:step:2> ;
    ik:result <urn:plan:dead:step:1> .
<urn:plan:dead:step:1> a ik:Step ; ik:verb "Source" ; ik:resolves <urn:demo:a> .
<urn:plan:dead:step:2> a ik:Step ; ik:verb "{verb}" ; ik:resolves <urn:demo:b> .
"#
    )
}

#[test]
fn unreached_writes_are_refused() {
    let w = world();
    for verb in ["Sink", "Delete"] {
        let plan = disconnected_step(verb);
        let shapes = ikigai_shacl::validate_outcome(&plan, ikigai_vocab::SHAPES).unwrap();
        assert!(shapes.conforms, "{shapes:?}");
        let report = w.text("urn:plan:validate", &plan, &[]);
        assert!(report.contains("does not conform"), "{verb}: {report}");
        assert!(report.contains("urn:plan:dead:step:2"), "{report}");
        let graph = w.text("urn:plan:validate", &plan, &[("as", "text/turtle")]);
        assert!(graph.contains("sh:Violation"), "{graph}");
        assert!(graph.contains("urn:plan:dead:step:2"), "{graph}");
        assert!(w.eval(&plan, &[], &Capability::root()).is_err());
        assert!(w.drain().is_empty());
    }
}

#[test]
fn unreached_reads_warn_without_refusing() {
    let w = world();
    for verb in ["Source", "Exists", "Meta"] {
        let plan = disconnected_step(verb);
        let report = w.text("urn:plan:validate", &plan, &[]);
        assert!(report.contains(" conforms:"), "{verb}: {report}");
        assert!(report.contains("warning"), "{report}");
        assert!(report.contains("urn:plan:dead:step:2"), "{report}");
        let graph = w.text("urn:plan:validate", &plan, &[("as", "text/turtle")]);
        assert!(graph.contains("sh:Warning"), "{graph}");
        let triples: Vec<_> = oxttl::TurtleParser::new()
            .for_slice(graph.as_bytes())
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(
            triples.iter().any(
                |t| t.predicate.as_str() == "http://www.w3.org/ns/shacl#conforms"
                    && matches!(&t.object, oxrdf::Term::Literal(value) if value.value() == "true")
            ),
            "{graph}"
        );
        assert!(triples.iter().any(|t|
            t.predicate.as_str() == "http://www.w3.org/ns/shacl#focusNode"
                && matches!(&t.object, oxrdf::Term::NamedNode(node) if node.as_str() == "urn:plan:dead:step:2")
        ), "{graph}");
        assert!(graph.contains("urn:plan:dead:step:2"), "{graph}");
        let answer = w
            .eval(&plan, &[], &Capability::root())
            .expect("a warning permits execution");
        assert_eq!(String::from_utf8(answer.bytes).unwrap(), "one\ntwo\nthree");
        assert!(!w
            .drain()
            .iter()
            .any(|request| request.contains("urn:demo:b")));
    }
}

/// A named reference is an execution dependency even without a pipe edge.
#[test]
fn a_step_reached_through_a_bound_name_is_not_dead() {
    let w = world();
    for verb in ["Sink", "Delete", "Source", "Exists", "Meta"] {
        let plan = disconnected_step(verb)
            .replace(
                "ik:resolves <urn:demo:b> .",
                "ik:resolves <urn:demo:b> ; ik:binds \"saved\" .",
            )
            .replace(
                "ik:resolves <urn:demo:a> .",
                "ik:resolves <urn:demo:a> ; ik:argument <urn:plan:dead:step:1:arg:in> .\n\
                 <urn:plan:dead:step:1:arg:in> a ik:Argument ; ik:inputName \"in\" ;\n\
                 ik:ref <urn:plan:dead:var:saved> .",
            );
        let report = w.text("urn:plan:validate", &plan, &[]);
        assert!(report.contains(" conforms:"), "{verb}: {report}");
        assert!(!report.contains("warning"), "{report}");
    }
}

#[test]
fn delete_plan_step_omits_unfed_content_and_receives_pipeline_value() {
    let plan = r#"
@prefix ik: <https://ikigai-rs.dev/ns#> .
<urn:plan:delete> a ik:Process ; ik:step <urn:plan:delete:step:1> ;
    ik:result <urn:plan:delete:step:1> .
<urn:plan:delete:step:1> a ik:Step ; ik:verb "Delete" ; ik:resolves <urn:demo:delete> .
"#;
    let w = world();
    w.eval(plan, &[], &Capability::root()).unwrap();
    assert_eq!(w.drain(), ["Delete urn:demo:delete []"]);

    let fed = plan.replace(
        "ik:step <urn:plan:delete:step:1> ;",
        "ik:step <urn:plan:delete:step:1>, <urn:plan:delete:step:2> ;",
    ).replace(
        "ik:resolves <urn:demo:delete> .",
        "ik:resolves <urn:demo:delete> ; ik:pipeFrom <urn:plan:delete:step:2> .\n<urn:plan:delete:step:2> a ik:Step ; ik:verb \"Source\" ; ik:resolves <urn:demo:store> .",
    );
    w.eval(&fed, &[], &Capability::root()).unwrap();
    assert_eq!(
        w.drain(),
        [
            "Source urn:demo:store []",
            "Delete urn:demo:delete [content=stored]"
        ]
    );
}
