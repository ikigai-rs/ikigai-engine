//! The module recipe as one test over the plan space: `ikigai-conformance` walks every
//! endpoint `ikigai_engine::plan_space::space()` binds and reports every violation at once.
//!
//! Reader-only, like the round trip: without `plan-reader` there is no plan space.
#![cfg(feature = "plan-reader")]

//! The kernel is the smallest one the three plan doors can answer in:
//!
//! - the plan space itself, the space under test;
//! - `ikigai_shacl::space()`, because `urn:plan:validate` (and `urn:plan:eval`, which
//!   validates first) is a sub-request to `urn:shacl:validate`. Until ikigai-shacl is on core
//!   0.5, that door is reached through `tests/support/shacl.rs`, under the same name. It is ANOTHER module's door,
//!   held to the recipe by its own conformance test in ikigai-shacl, so the walk is scoped
//!   with `Suite::own` to the plan doors and the stub: `shacl-validate` is INHERITED, listed
//!   on the report's `inherited:` line and not walked at all (an opt-out still ran the static
//!   checks over it). The inherited list is pinned exactly below;
//! - one stub step target, `urn:t:hello`, declared here and held to the recipe like the
//!   plan doors: the plan every fixture passes is one `Source` of it;
//! - a JSON Meta renderer, because `urn:plan:requires` reads each step's contract with a
//!   `Meta` request rendered as `application/json`, as the engine does.
//!
//! Each plan door is declared `cacheable`: every answer is marked cacheable and is exactly as
//! cacheable as what it read, and over a pure step that is cacheable, so a dependency that
//! silently made one volatile is a red test here.
//!
//! `BODIES` (conformance 0.12.0) compares each door's `invoke` with its `invoke_body`
//! directly, so the suite is handed the kernel's own root (`Suite::body_space`). No plan door
//! declares a `reads_body` argument, so `BODY-INPUTS` has nothing to probe and the kernel
//! needs no content store.
//!
//! One space declaration: `plan_space::space()` is configuration-free, so it is self-named
//! `urn:iki:space:engine:plan`.

// Core 0.5 cascade (ledger #4624): waits for ikigai-shacl's release on core 0.5, then binds
// `ikigai_shacl::space()` again. See the file.
#[path = "support/shacl.rs"]
mod shacl;

use ikigai_conformance::{Expected, Fixture, Suite};
use ikigai_core::{
    Description, EndpointSpace, Exact, Fallback, FnEndpoint, Invocation, Kernel, MetaRenderer,
    ReprType, Representation, Space, Verb,
};
use std::sync::Arc;

/// One step, `source urn:t:hello`, and its result is the plan's.
const PLAN: &str = r#"@prefix ik: <https://ikigai-rs.dev/ns#> .
<urn:plan:hello> a ik:Process ;
    ik:output "text/plain" ;
    ik:step <urn:plan:hello:step:1> ;
    ik:result <urn:plan:hello:step:1> .
<urn:plan:hello:step:1> a ik:Step ;
    ik:verb "Source" ;
    ik:resolves <urn:t:hello> .
"#;

/// The three plan doors, by description id.
const PLAN_DOORS: [&str; 3] = ["plan-eval", "plan-validate", "plan-requires"];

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

fn hello() -> FnEndpoint {
    FnEndpoint::new("hello", |_inv: &Invocation<'_>| {
        Ok(Representation::new(ReprType::new("text/plain"), b"hello".to_vec()).cacheable())
    })
    .with_description(
        Description::new("hello")
            .title("Hello")
            .summary("A constant: the step every conformance plan resolves.")
            .verb(Verb::Source)
            .verb(Verb::Meta)
            .output("text/plain"),
    )
}

#[test]
fn conforms() {
    // One shared root: the kernel resolves through it, and `BODIES` resolves each door in
    // the same `Arc` to call `invoke` and `invoke_body` directly.
    let root = Arc::new(Fallback::new(vec![
        Arc::new(ikigai_engine::plan_space::space()) as Arc<dyn Space>,
        Arc::new(shacl::space()),
        Arc::new(EndpointSpace::new().bind(Exact::new("urn:t:hello"), hello())),
    ]));
    let kernel = Kernel::with_meta_renderer(root.clone(), Arc::new(JsonRenderer));
    let suite = PLAN_DOORS
        .iter()
        .fold(Suite::new(), |suite, id| {
            suite
                .own(*id)
                .fixture(Fixture::new(*id, Verb::Source).arg("in", PLAN))
                .cacheable(*id)
        })
        .own("hello")
        .pure("hello")
        .cacheable("hello")
        .self_named_space("engine:plan", ikigai_engine::plan_space::space)
        .body_space(root);
    let report = suite.run_blocking(&kernel);
    // Nothing unprobed: without `body_space` every door's `BODIES` comparison is reported
    // unprobed ("the module space is unavailable") on a report that is otherwise clean, so
    // this is what keeps the wiring from silently falling off.
    report.assert_clean_with(&Expected::new().nothing_unprobed());
    // The three plan doors and the stub are walked; a fourth plan door bound without a
    // fixture, a `cacheable` line and an `own` changes one of these.
    assert_eq!(
        &*report.walked,
        ["plan-eval", "plan-validate", "plan-requires", "hello"],
        "every door this crate owns is walked: {report}"
    );
    // ikigai-shacl's door, bound only because `urn:plan:validate` composes it, and nothing
    // else: a dependency that gains a door here turns this red instead of joining silently.
    assert_eq!(
        report.declared.inherited,
        ["shacl-validate"],
        "only ikigai-shacl's door is inherited: {report}"
    );
    assert_eq!(
        ikigai_core::space_iri("engine:plan").as_str(),
        ikigai_engine::plan_space::SPACE_ID
    );
}
