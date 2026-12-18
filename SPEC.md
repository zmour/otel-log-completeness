# Spec: OTel log completeness — V1

## Objective

Let a SOC or an auditor answer one question from the stored logs alone:
*did everything the source emitted reach the backend, and if not, what is missing?*

## Wire format

Three record attributes reuse names from the draft Audit Logging OTEP
([community#2409](https://github.com/open-telemetry/community/pull/2409)).
The draft is not accepted and names may change. Compared on 2026-12-18 with its
[data model](https://github.com/apeirora/opentelemetry-specification/blob/auditing/specification/audit/data-model.md):
same names, numbering from 1, one UUID per stream. One difference: the draft puts
`audit.sequence.end` on the last log record, this project puts it on the last checkpoint,
because the last log record is only known once the process stops.

| Attribute | On | Meaning |
|---|---|---|
| `audit.sequence.stream_id` | every record | One emitting process. New value on every start and after a fork |
| `audit.sequence.number` | log records | 1, 2, 3… within the stream, assigned before any queue |
| `audit.sequence.end` | last checkpoint | `true` on a clean shutdown |

Proposed addition: a **checkpoint** record, event name `audit.sequence.checkpoint`,
with `audit.sequence.last_number` = highest number assigned so far. It is sent every
`checkpoint_interval` seconds, idle streams included, and once at shutdown.
Checkpoints are cumulative: losing one changes nothing once a later one arrives.

## Verdict rules

`expected` = max(highest `last_number`, highest `number` received).
`missing` = `expected` − distinct numbers received. Duplicates never hide a loss.

| Verdict | Condition |
|---|---|
| `LOSS` | `missing` > 0. Exact up to the last checkpoint received |
| `COMPLETE` | nothing missing and the end checkpoint was received |
| `UNPROVEN` | nothing missing, but no end checkpoint: records emitted after the last one seen cannot be judged (crash, or stream still open) |
| `ABSENT` | a source listed in the inventory sent nothing at all |

`UNPROVEN` is never reported as complete.

## Success criteria

1. In every lab scenario, `missing` equals the ground truth, or the verdict is `UNPROVEN`/`ABSENT`.
2. A clean run gives `COMPLETE`, with no false loss (attribute limit aside), also when the backend stores duplicates.
3. The processor drops no record itself and does not raise into the application.

## Boundaries

- Not tamper-proof: no signature or hash chain (that is the draft OTEP's job).
- Sees nothing that was lost *before* it: an event never handed to the SDK has no number.
- A record already at the SDK attribute limit (128 by default) cannot carry the number. It is
  still sent, and counted as missing: a false alarm, never a false `COMPLETE`.
- Records emitted after `shutdown()` are ignored by the SDK and are not covered.
- Must be placed after any intentional filter or sampler, otherwise that shows as loss.

## Out of scope (deferred)

- OpenTelemetry Collector processor (Go) for sources that cannot number their own logs.
- Counter persistence across restarts.
- Other SDK languages.
