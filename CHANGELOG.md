# Changelog

## Unreleased

**For hosts:** rows titled "contract unavailable" no longer appear in `urn:kernel:catalog`
and `urn:kernel:actions`. When a mounted peer is silent, its doors are missing for that
read, and they come back at the next read.

A mount now says why a peer's door has no description, instead of showing a stand-in row
(ledger #5549). The mount reports one of these outcomes:

- The peer did not answer in time: `Unresolved` with `Timeout`.
- The peer does not bind the name: `Absent`, for as long as the mount keeps a contract it
  read (`CONTRACT_TTL`, 5 seconds by default).
- Any other failure: `Unresolved` with its failure class. The peer's own words are not
  included.

When a listing fails, the mount reports one gap at its origin and no invented row. A peer
that does not list its doors is one opaque gap. A walk over a silent peer is therefore not
complete. A `describe` (a Meta) of such a door is refused in the kernel's own words, of the
same class. A read (`source`) still goes to the peer, which checks the caller's capability
and arguments itself. The stderr line for each peer and reason, the 30-second cooldown and
the contract memo are unchanged. `describe()` and `entries()` answer as before. The
`ikigai-core` and `ikigai-vocab` floors are now 0.5.20. Nothing stored changes, and the
wire does not change, so an older peer works as before.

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

A mount now bounds how many copies of one request it forwards at once for one caller: 8
by default (`MountedRemote::forwards_per_request`, the host setting
`mount.forwards.per_request`; `0` removes the bound). The ninth copy is refused at once with
`retry-after` and no delay, in a sentence that names the request's name, the mount, the bound
and the setting. Another caller, another name, or the same name with other arguments is not
affected. This ends a loop between two hosts that mount each other's names: `source`,
`describe` and `list` of a looping name now end with the refusal instead of waiting for a
transport deadline. A mount's contract read (`Meta`) and its listing count under the same
bound. A `retry-after` from the peer's `Meta` is passed on as the answer, not recorded as
silence. A mount given its transport's deadline (`MountedRemote::call_deadline`) sends it as
the time left when the run has none, so the peer stops by the time this side stops waiting. A
run with its own deadline keeps it. Wire v9; older peers answer as before.

Callers with no principal share one count per request, and a mount's contract read and its
listing count under root, so every caller's describe of one name shares one count. A
`--prefer` mount answers a read refused by the bound from the local copy, as it does any
`retry-after`. A listing refused by the bound refuses every new listing through that mount
until those in flight have ended, so a loop of listings over the real doors (which list twice
per lap) stays small. A forward is not sent after its peer answered the contract read with
`retry-after`: that answer is returned. A forward whose contract read the bound refused, and
which holds a reference, is refused with the same `retry-after` rather than sent without its
contract (the reference could go as the document's content where the peer wants its name).
The placeholder contract of a name whose contract read timed out or was told "not now" (by
the peer or by the bound), and the `mount-unavailable` row, are never kept by the kernel, so
a burst that reached the bound, or a peer silent once, leaves no short tool list behind. A
placeholder for a lasting failure (a peer with no Meta renderer, or one that refuses a name's
`Meta`) is kept as before, so a catalog read does not ask that peer again for each name. A
forward's "not now" is returned once: a retry placed directly around the mount calls the peer
again, unless the request holds a reference. The stderr line for a refused describe no longer
gives advice about a Meta renderer.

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
