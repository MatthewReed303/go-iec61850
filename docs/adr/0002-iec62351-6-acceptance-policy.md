# ADR 0002: IEC 62351-6 verification, assessment and an opt-in strict acceptance policy

- Status: Accepted (2026-12-01)
- Scope: the policy for GOOSE, SV and R-GOOSE/R-SV authentication results;
  no code and no wire format change in this record

## Context

[ADR 0001](0001-routable-goose-sv.md) added R-GOOSE and R-SV (package
`rsession`) with HMAC-SHA256 authentication and deferred the layer-2
IEC 62351-6 extension (the security bits of Reserved 1, Reserved 2 and the
extension field after the APDU), because IEC 62351-6 was not available and
no reference implementation of the extension exists. Nothing has changed
there: the specification set used for this repository's spec reviews still
does not hold IEC 62351-6 (2007 or 2020), IEC TR 61850-90-5 or
IEC 61850-8-1/9-2 Amendment 1.

Before that extension is built, the maintainer decided (2026-12-01) how its
results, and those of `rsession`, reach an application. The question is
what a subscriber does with a frame whose authentication fails, whose key
it does not hold or whose key has expired. Two pulls disagree:

- A protection or control scheme depends on GOOSE and SV supervision
  (timeAllowedToLive, stream state) and on recovering keys after a key
  change. A receiver that drops every frame it cannot verify can turn a
  key-distribution fault into a loss of every protected input.
- A site that requires authenticated input wants an unverified frame never
  to reach its logic, and wants that rule enforced by the library rather
  than at every handler (SEC-R02 in the organisation standards,
  `standards/security.md`, "Application-defined enforcement").

Today a layer-2 subscriber has no verification at all (KNOWN_LIMITATIONS.md,
"GOOSE and Sampled Values"; SECURITY.md, "IEC 62351"), and `rsession`
refuses every SPDU that does not verify: unsecured SPDUs unless
`Config.Insecure` is set, unknown keys, failed signatures and replays are
counted (`rsession/transport.go`, `Stats`: `Unsecured`, `UnknownKey`,
`AuthFailed`, `Replayed`) and reported to `Config.OnReject`; they never
reach the subscriber (ADR 0001, "Rejections"). `rsession` has no notion of
key expiry: `TimeOfCurrentKey` and `TimeToNextKey` are sent verbatim, and a
key the `KeyProvider` returns from `LookupKey` verifies as any other
(`rsession/keys.go`, `Key`).

## Decision

### Three separate concepts

Authentication of GOOSE, SV and their routable forms is handled as three
concepts that are designed, configured and reported separately:

1. **Protocol processing** — what IEC 62351-6 and the profile it secures
   prescribe: computing and checking the authentication value, key
   handling (lookup, change, recovery of a missing key), replay
   protection and supervision. The library implements it as the standard
   says, once the standard is available, and never weakens it to satisfy
   an application policy.
2. **Security assessment** — the outcome of protocol processing for one
   frame or SPDU, as a fact: verified with the current key, verified with
   an expired key, unverified (no authentication, or no key held), failed
   authentication, replayed. The library exposes the actual assessment
   (OBS-R02, `standards/observability.md`, "Security-relevant facts"); it
   never reports a frame as better verified than it was.
3. **Application acceptance** — whether a frame with a given assessment
   reaches the application's data path. This is configured by the
   application, separately from protocol processing.

### An opt-in strict application acceptance policy

The library gets an opt-in **strict application acceptance policy**: when
the application configures it, only frames verified with a current key
reach the subscriber's data path; every other assessment is rejected,
counted and reported with its assessment. It is off unless configured,
and enabling it is explicit (a named option, not a side effect of another
setting). Without it the library applies **standards-profile processing**:
the behaviour the standard prescribes for the profile, with the assessment
exposed on what it delivers.

The table states the intended difference between the two. It is a policy
distinction, not a normative state machine: the standards-profile column
is the behaviour to be confirmed against IEC 62351-6:2020 for each profile
(see "To be checked" below), and where the standard says otherwise the
standard wins and this record is amended.

| Situation | Assessment exposed | Standards-profile processing | Strict application policy |
|---|---|---|---|
| Valid authentication under the current key | verified, current key | delivered | delivered |
| Authentication fails | failed authentication | as the standard prescribes; never delivered as authenticated | rejected; counted and reported |
| No key held for the key the frame names | unverified, no key | key recovery started as the standard and the key management prescribe; the frame is never delivered as authenticated | rejected until the key is held; key recovery continues |
| The last key held has expired | verified with an expired key | as the standard prescribes for key change and expiry; never delivered as current-key-authenticated | rejected; key recovery continues |
| Replay | replayed | as the standard prescribes; never delivered as a new frame | rejected; counted and reported |
| No authentication where the configuration requires it | unverified, no authentication | as the standard prescribes; never delivered as authenticated | rejected; counted and reported |

### Constraints

Whatever the policy:

- **Supervision and key recovery stay.** The supervision the profile makes
  mandatory (for GOOSE and SV: timeAllowedToLive and the stream state the
  subscriber reports) and the recovery of missing or expired keys keep
  running under the strict policy. Strict rejection decides what reaches
  the application's data; it does not switch off supervision, and a stream
  whose frames are all rejected is reported by supervision as it would be
  for lost frames.
- **No silent downgrade.** No setting, default or fallback turns a
  required authentication into an optional one without the application
  having configured it, and no assessment is upgraded on the way to the
  application. An expired-key verification is never represented as
  current-key-authenticated.
- **The actual verification status is exposed** with every frame
  delivered and with every rejection (typed, per OBS-R02), so that an
  application under standards-profile processing can apply its own rule.
- **Strict rejection is explicitly configurable** and documented with what
  it rejects.
- **The conformance profile is documented.** Before the strict policy is
  released, the documentation states whether rejecting what the standard's
  profile would deliver changes the profile the device implements (what a
  PICS or PIXIT would have to say). Until that is checked against the
  standard, strict processing is documented as a local application policy,
  not as a conformance profile.
- **No physical fail-safe action in the library.** The library reports
  assessments, rejections and supervision state; what a lost or rejected
  input means for the process (for example treating it as invalid) is the
  application's decision, as it already is for a supervision timeout
  (GOOSE.md, SV.md).
- **Each profile is checked on its own.** Layer-2 GOOSE, layer-2 SV, and
  R-GOOSE/R-SV are checked individually against the standard; a result for
  one is not carried over to another.
- **Compatibility.** The policy is added without an incompatible API change
  (go-iec61850 is v1): new options and assessment values are additive, and
  the defaults of existing types do not change silently.

### R-GOOSE and R-SV today

This record changes no behaviour of `rsession`. Its refusals in the rows
"authentication fails", "no key", "replay" and "no authentication where
required" already behave as the strict column, and its secure defaults
(ADR 0001; organisation ADR-0010) stay. Two differences from this record
remain and are follow-up work, each with its own change:

- `rsession` has no key expiry, so it cannot report "verified with an
  expired key"; a `KeyProvider` that keeps an expired key in `LookupKey`
  makes it verify as current. Distinguishing it needs an additive change
  to the key or the provider.
- Rejections are reported as errors to `Config.OnReject` and counters, not
  as an assessment on a delivered frame; delivered frames carry none,
  because only verified SPDUs are delivered.

Whether the routable profile, as IEC 62351-6 and IEC 61850-8-1/9-2
Amendment 1 define it, requires delivering any unverified SPDU (for
supervision or key recovery) is one of the points checked below; if it
does, it is added as standards-profile processing without loosening the
current defaults silently.

### Layer-2 wire format: blocked

The layer-2 extension stays **blocked**, as ADR 0001 decided. It is not
implemented until both are available:

- IEC 62351-6:2020 (Edition 2), the edition to implement; and
- independent evidence: an independent implementation to interoperate
  with, or published test vectors from a source other than this
  repository.

## To be checked once IEC 62351-6:2020 is available

This record cites no clause numbers of IEC 62351-6, because the document
was not available to verify them. When it is, the clauses that define the
following are identified, cited with their numbers and printed pages, and
compared with this record; a difference is recorded in a new ADR:

- the layer-2 extension: the meaning of the security bits of Reserved 1 and
  of Reserved 2, the ASN.1 of the extension field, the input of the
  authentication value and how a frame names its key (the wire format,
  per profile: GOOSE and SV);
- the supported authentication algorithms per profile and their code
  points (to compare with ADR 0001's HMAC-SHA256 table, and for AES-GMAC);
- receiver processing when authentication fails, when no key is held for
  the key the frame names, and when a frame carries no authentication but
  authentication is configured;
- key validity and key change: the meaning of the key time fields
  (`TimeOfCurrentKey`, `TimeToNextKey` in the routable header), whether a
  period exists in which an old or expired key is still accepted, and what
  a receiver does when its last key expires;
- key recovery and the role of the key management (IEC 62351-9) when a key
  is missing or expired;
- replay protection per profile, and how it relates to stNum/sqNum and to
  the SPDU number;
- the interaction of authentication results with supervision
  (timeAllowedToLive, LGOS/LSVS state);
- the routable profile: what IEC 62351-6 adds to or requires of
  IEC TR 61850-90-5 and IEC 61850-8-1/9-2 Amendment 1;
- conformance statements: what the standard requires a PICS, PIXIT or
  conformance profile to declare, including any local acceptance policy.

## Consequences

- The design of layer-2 IEC 62351-6, when it is unblocked, has a fixed
  shape: protocol processing per the standard, an assessment on every
  frame, and acceptance as a separate, application-configured policy with
  an opt-in strict mode.
- Applications can require authenticated GOOSE and SV input without
  disabling supervision or key recovery, and without the library taking a
  process action.
- No release follows from this record. KNOWN_LIMITATIONS.md, SECURITY.md,
  GOOSE.md, SV.md and docs/FEATURE-STATUS.md keep stating that layer-2
  IEC 62351-6 is not implemented.
