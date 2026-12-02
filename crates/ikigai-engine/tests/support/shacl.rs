//! `urn:shacl:validate` across two cores, for tests only.
//!
//! Core 0.5 cascade: waits for ikigai-shacl's release on core 0.5. Remove this file, the
//! `ikigai-core-04` alias in `Cargo.toml` and every `shacl::space()` mount, and bind
//! `ikigai_shacl::space()` directly again, once that release is on crates.io.
//!
//! ikigai-shacl 0.7 links ikigai-core 0.4, so its `Space` cannot be bound in this crate's core
//! 0.5 kernel. This endpoint is bound there in its place, under the same IRI and name
//! (`shacl-validate`). It runs the real `urn:shacl:validate` on a kernel of the OLD core of
//! its own (`ikigai-core-04`), and only text crosses: the inline `data`, `shapes` and `as`
//! arguments go over as bytes, and the report comes back as bytes with its media type. The
//! caller's capability is carried by value (root, or its scopes and principal), because
//! the validator takes its time budget from it. A resource IRI for `shapes` would be resolved
//! on the old kernel, which binds nothing else. The plan doors always send the shapes
//! inline.

use std::sync::Arc;

use async_trait::async_trait;
use ikigai_core::{
    ArgSpec, Capability, Description, Endpoint, EndpointSpace, Error, Exact, Invocation, ReprType,
    Representation, Result, Verb,
};
use ikigai_core_04 as old;

const XSD_STRING: &str = "http://www.w3.org/2001/XMLSchema#string";
const TURTLE: &str = "text/turtle";
const JSON: &str = "application/json";

/// A space binding `urn:shacl:validate` to the real validator on its own core 0.4 kernel.
pub fn space() -> EndpointSpace {
    EndpointSpace::new().bind(
        Exact::new("urn:shacl:validate"),
        Validate {
            kernel: old::Kernel::new(Arc::new(ikigai_shacl::space())),
        },
    )
}

struct Validate {
    kernel: old::Kernel,
}

/// The caller's capability, rebuilt on the old core.
fn capability(caller: &Capability) -> Result<old::Capability> {
    let mut carried = match caller.scopes() {
        _ if caller.is_root() => old::Capability::root(),
        Some(scopes) => old::Capability::scoped(scopes.iter().cloned()),
        None => old::Capability::scoped(Vec::<String>::new()),
    };
    if let Some(principal) = caller.principal() {
        carried = carried
            .with_principal(principal)
            .map_err(|e| Error::Endpoint(format!("urn:shacl:validate: {e}")))?;
    }
    Ok(carried)
}

#[async_trait]
impl Endpoint for Validate {
    async fn invoke(&self, inv: &Invocation<'_>) -> Result<Representation> {
        let mut request = old::Request::new(
            old::Verb::Source,
            old::Iri::parse("urn:shacl:validate").expect("a valid IRI"),
        )
        .with_arg("data", old::ArgRef::Inline(inv.inline_str("data")?.into()))
        .with_arg(
            "shapes",
            old::ArgRef::Inline(inv.inline_str("shapes")?.into()),
        );
        if let Some(as_type) = inv.optional_str("as")? {
            request = request.with_arg("as", old::ArgRef::Inline(as_type.into()));
        }
        let served = self
            .kernel
            .issue(request, &capability(inv.capability)?)
            .await
            .map_err(|e| match e {
                old::Error::MissingArgument(name) => Error::MissingArgument(name),
                old::Error::InvalidArgument { name, detail } => {
                    Error::InvalidArgument { name, detail }
                }
                other => Error::Endpoint(other.to_string()),
            })?;
        let mut repr_type = ReprType::new(served.repr_type.media_type.as_str());
        for (key, value) in &served.repr_type.params {
            repr_type = repr_type.with_param(key.as_str(), value.as_str());
        }
        let answer = Representation::new(repr_type, served.bytes);
        // The validator's answer is a pure function of its inline arguments.
        Ok(match served.expiry {
            old::Expiry::Never => answer.cacheable(),
            _ => answer,
        })
    }

    fn name(&self) -> &str {
        "shacl-validate"
    }

    fn describe(&self) -> Description {
        // The contract ikigai-shacl 0.7 declares for this door, restated on this core.
        Description::new("shacl-validate")
            .title("SHACL validate")
            .summary(
                "Validate an RDF data graph against a SHACL shapes graph (ikigai-shacl on its \
                 own core 0.4 kernel, for tests).",
            )
            .verb(Verb::Source)
            .verb(Verb::Meta)
            .input(
                ArgSpec::new("data")
                    .summary("the RDF data graph to validate, as Turtle")
                    .class(XSD_STRING),
            )
            .input(
                ArgSpec::new("shapes")
                    .summary("the SHACL shapes graph, as inline Turtle")
                    .class(XSD_STRING),
            )
            .input(
                ArgSpec::new("as")
                    .summary("report representation: text/turtle (default) or application/json")
                    .class(XSD_STRING)
                    .one_of([TURTLE, JSON])
                    .default_value(TURTLE)
                    .optional(),
            )
            .output("text/turtle;charset=utf-8")
            .output("application/json;charset=utf-8")
    }
}
