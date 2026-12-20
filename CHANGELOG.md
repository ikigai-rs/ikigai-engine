# Changelog

## 0.8.1

Frontends can evaluate background reads without adding them to an open Lisp buffer using the new `Session::eval_background` and `Session::eval_background_async` methods.

## 0.8.0

All three crates moved to ikigai-core 0.5.7 (and ikigai-vocab 0.5.7, ikigai-store 0.7.1, ikigai-rdf 0.7.0), so a host on core 0.5 can use them. Core's types are in their APIs, so this is a minor release. Cached answers whose computation met no depth refusal are now reused at any depth within the nesting budget (core's clean reuse). The time a mounted peer is told it has left is measured on the kernel's own clock, not on a temporal corridor's pinned instant. An intray `match=` that runs past its time budget is now refused as over budget (`over budget: …`) instead of as a timeout (`timeout: …`), following ikigai-store 0.7; the message, which names the budget and how to narrow the query, is unchanged. No persisted state changes.

## 0.7.3

Plan requests that sent an unreadable `as` value now receive an error naming the argument instead of silently getting the default result or report format. Omit `as` to keep the default. Intray drops distinguish missing `content` from non-inline `content`. No persisted state changes.
