# Changelog

## Unreleased

The engine now refuses a piped or positional value when the target declares a closed
Source action with no inputs. For example, `source urn:test:fixed hello` now reports
“urn:test:fixed takes no value.” Call the target without the value or choose one that
accepts it. If the engine cannot read the contract, it still sends the value to `in`
and reports that the contract was unavailable.

A mount now refuses a request whose time is pinned, for example
`source urn:far:time:now as-of=2020-01-01T09:21:00Z`. Before, the peer answered with its
live time and nothing said so. The refusal is `unsupported`, names the mount and the
name, and says to read it without `as-of=` or from a kernel that serves it itself. This
covers alias, `--override` and `--prefer` mounts, streamed reads and `describe` (a Meta).
A `--prefer` mount does not fall back to the local name. Reads with no pinned time are
unchanged.

Scripts now keep lines beginning with `#` inside `:lisp` blocks, so Lisp booleans,
characters and vectors reach the evaluator. `#` comments still work outside blocks.
Stored scripts invoked by `script` now run without changing an open interactive Lisp
buffer. Their own `:lisp` through `:end` blocks evaluate as a single program, and
unmatched block delimiters report the script and line.

In a stored script only `:end` closes a block, as in a script file: a blank line inside one
is ignored. A stored script that ended its block with a blank line is now refused, naming
the line that opened it; add `:end`. A script's answer no longer starts with the prompt's
"lisp mode" line. Scripts run through `Engine::run_script` also end blocks only at
`:end`; scripts that relied on a blank line should add `:end`.

## 0.8.2

A bare `delete` now works with endpoints that reject undeclared arguments.

### Upgrade

A `delete` with nothing after the target and no piped value no longer sends empty `content`.
An endpoint that requires `content` on Delete now reports it missing. To send an empty value
on purpose, write `content=""` where the target declares it. Nothing persisted changes.

A `sink` with a readable, closed contract now refuses a leading `name=value` word
if the target does not declare that name. To write the word as text, use `content="…"`.
For example, change `sink urn:file:note a=b` to `sink urn:file:note content="a=b"`.
The same rule applies to `demo <value>` and `history <value>`.

## 0.8.1

Frontends can evaluate background reads without adding them to an open Lisp buffer using the new `Session::eval_background` and `Session::eval_background_async` methods.

## 0.8.0

All three crates moved to ikigai-core 0.5.7 (and ikigai-vocab 0.5.7, ikigai-store 0.7.1, ikigai-rdf 0.7.0), so a host on core 0.5 can use them. Core's types are in their APIs, so this is a minor release. Cached answers whose computation met no depth refusal are now reused at any depth within the nesting budget (core's clean reuse). The time a mounted peer is told it has left is measured on the kernel's own clock, not on a temporal corridor's pinned instant. An intray `match=` that runs past its time budget is now refused as over budget (`over budget: …`) instead of as a timeout (`timeout: …`), following ikigai-store 0.7; the message, which names the budget and how to narrow the query, is unchanged. No persisted state changes.

## 0.7.3

Plan requests that sent an unreadable `as` value now receive an error naming the argument instead of silently getting the default result or report format. Omit `as` to keep the default. Intray drops distinguish missing `content` from non-inline `content`. No persisted state changes.
