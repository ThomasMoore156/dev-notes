# Healthtech Cutovers: Managing Third-Party TXT Records Through 3 Verification Gates

A healthtech hostname cutover needs a rollback path that preserves the evidence used to authorize patient-notification email. A third-party service accepting its verification TXT token establishes a narrower result than that operational requirement, so treating its green status as permission to remove other services' entries creates an avoidable gap in the change record.

Short answer: manage third-party verification TXT records as individually owned assertions, preserve unrelated values at the same DNS name, and require 3 separate gates before retiring the old path: ownership verification, email-authentication evidence, and reconciliation of the cutover with its rollback state. For this design, deliverability evidence determines readiness; a tidy zone alone does not.

Keep the evidence.

This note proposes a change-control method for an illustrative patient-notification hostname, `notify.clinic.example`. The hostname and the gates below are design examples, not reports of a deployment. The central question is which observations justify a reversible cutover when several services have legitimate claims represented in DNS.

## What do third-party service verification TXT records actually prove?

A verification token should be interpreted according to the issuing service's verification contract. Do not infer a universal expiration rule, a universal permission to delete the record after acceptance, or proof of email delivery from the presence of a token. Capture the service's documented retention requirement before deciding whether its entry is temporary. If that requirement is unknown, the proposed change is missing an input.

DMARC provides a useful boundary for the evidence model. RFC 7489 describes policy discovery through DNS TXT records at the `_dmarc` name and evaluates identifier alignment using SPF or DKIM authentication results. An unrelated service-verification token does not supply those authentication results. A successful DMARC evaluation is also distinct from a claim that a particular notification reached a patient's inbox; the standard discusses receiver policy and reporting, and leaves room for local receiver handling.

These are different assertions.

For the cutover, record them separately: the new service accepted its ownership proof; a controlled message produced the intended authentication and alignment evidence; and the notification workflow reached the delivery milestone that the application actually records. Define that last milestone precisely. An application's acceptance event and a receiver's handling decision belong at different points in the evidence chain, and an audit trail should preserve that distinction rather than collapse everything into a single “verified” flag.

The exact service-verification contract is an external dependency. Its acceptance and retention behavior cannot be established from the DMARC specification.

## Derive the change unit from the rollback requirement

The proposed unit of change is an assertion with an owner, purpose, and lifecycle. For `notify.clinic.example`, keep the exact owner name, record type, original value, intended value, responsible team, service relationship, and evidence reference in the change record. Treat `_dmarc.notify.clinic.example` as its own owner name when it is the applicable policy location; do not assume that every domain has an explicit policy there, because RFC 7489 also specifies policy discovery involving the organizational domain.

A deletion request therefore needs more than “the hostname moved.” It needs an assertion owner who can explain why that particular proof is no longer required, plus a comparison against the approved rollback state. This adds review work. The benefit is that a hostname-routing decision does not silently become permission to revoke another integration's ownership proof.

For example, suppose an illustrative inventory contains 2 opaque TXT values, one assigned to the retiring notification integration and one to a separate support integration. The desired replacement adds the new notification proof while retaining both existing assertions during validation. Later cleanup names only the retiring integration's exact value. Those counts describe the example inventory; they are not limits imposed by DNS or DMARC.

The dangerous shortcut is to express “add this token” as “replace the TXT collection with this token.” A change request that omits unrelated entries cannot demonstrate that those assertions survive. Require the proposed before-and-after collection in review, even when the chosen DNS control interface exposes only individual-record operations.

Idempotency belongs here. Give the approved operation a stable change identifier, retain its input snapshot, and make a repeated request converge on the same intended collection. An exactly-once mindset means reconciling the intended state with the observed result and retaining an audit trail; it does not justify assuming that a retried external write executed exactly once.

## A narrow Go planner makes preservation reviewable

The following example plans additions for an already inventoried collection of TXT values at one owner name. It deliberately accepts and returns opaque values: it does not parse DMARC policy, discover DNS state, or implement a provider's update protocol. The returned Boolean indicates whether an addition was needed, allowing a caller to avoid an unnecessary write after a successful retry.

```go
package txtplan

import "fmt"

// PlanAdd preserves existing opaque values at one DNS owner name.
func PlanAdd(existing []string, token string) ([]string, bool, error) {
	if token == "" {
		return nil, false, fmt.Errorf("verification token is empty")
	}

	planned := append([]string(nil), existing...)
	for _, value := range existing {
		if value == token {
			return planned, false, nil
		}
	}

	return append(planned, token), true, nil
}
```

Exact equality is intentional. The planner neither trims opaque tokens nor deduplicates unrelated entries, because a preservation operation should not quietly become a normalization operation. It also returns a copied slice so that the plan can be reviewed independently of the caller's input.

This function solves one small problem.

Its limitation is explicit: it does not support concurrent-update detection or policy validation. The trade-off is a small, reviewable preservation function that requires a separate execution layer. It is not suitable for unattended DNS reconciliation on its own; that job needs a controller with documented conflict handling and an audit trail.

The execution layer still needs to detect intervening edits. Require it to reread and compare the inventory before applying an approved plan, or use a conditional update when the chosen interface documents that capability. If the snapshot changed, stop and reconcile. A correct in-memory addition cannot protect a later whole-collection replacement from overwriting someone else's concurrent edit. Record the read, approved plan, execution outcome, and subsequent observation under the same change identifier, with sensitive values excluded from broadly accessible logs.

## Compare evidence before choosing an operating model

The relevant selection axis is whether a workflow can preserve assertions and explain a delivery decision. Compare operating models after establishing that requirement; otherwise, the easiest interface can determine the evidence model by accident.

| Operating model | Evidence it can organize | Proposed boundary for this cutover |
| --- | --- | --- |
| Manual reviewed edits | Explicit before-and-after inventory and a human approval record | Require a fresh inventory before execution; copied notes alone do not establish the current state. |
| Declarative reconciliation | An intended collection with reviewable changes | Include independently owned assertions in the reconciliation boundary before allowing collection replacement. |
| Service-led onboarding | That service's verification result and documented token requirements | Attach separate email-authentication and rollback evidence before approving the hostname cutover. |

These are design criteria, not universal feature claims about implementations. A manual workflow may be adequate for an infrequent change with careful review; automation becomes attractive when repeated edits make reconciliation burdensome, but the automation must retain ownership boundaries and evidence rather than merely accelerate writes. Evaluate review effort, concurrent-change handling, access control, and failure recovery alongside operational cost. A quoted unit price does not answer whether the rollback remains defensible.

DMARC reports can contribute authentication evidence. RFC 7489 describes aggregate and failure reporting, but a report should not be treated as an application-specific receipt or as permission to distribute sensitive diagnostic content. Its privacy discussion matters for healthtech: keep the change ledger focused on configuration, decisions, and access-controlled evidence references, and avoid copying patient identifiers or message bodies into routine DNS change records.

Compliance has limits here. Domain authentication does not establish that a healthtech workflow meets its legal obligations. Obtain the applicable retention, access, and disclosure requirements from the organization's compliance process; a successful DNS verification is not a compliance determination.

## Roll out with 3 gates and an explicit retirement decision

Use a staged migration with a recorded decision at each gate. The staging described here is a proposed operating procedure, not a timing guarantee from a DNS standard.

1. **Ownership gate:** inventory the relevant assertions, retain the old path's required proofs, add the new proof, and attach the new service's acceptance evidence and retention requirement to the change record.
2. **Deliverability gate:** exercise a controlled notification, inspect the authentication and alignment evidence relevant to the sending identity, and reconcile the observed result with the application's declared delivery milestone. Choose the acceptance criteria before the test; a verification badge alone cannot satisfy them.
3. **Reconciliation gate:** compare the observed DNS collection with the approved plan and the rollback snapshot, account for intervening edits, and obtain an explicit decision about which old assertion can be retired.

If a gate fails, hold retirement. Reapply the approved rollback state through the same reviewed process, preserving unrelated owners' entries and recording what was actually observed afterward. Define the waiting and observation criteria using the deployed environment's DNS and service behavior rather than inventing a universal cutover duration.

The rollout ends when the selected delivery evidence is sufficient, the rollback state is accounted for, and every retired proof has an owner and a reason. Zone hygiene is then an auditable consequence of the migration, rather than a deletion campaign running ahead of it.

## Sources

References:

- RFC 7489, Domain-based Message Authentication, Reporting, and Conformance (DMARC). Sections 3–6 describe authentication, alignment, and policy discovery; Section 7 covers reporting; Section 9 discusses privacy considerations. https://datatracker.ietf.org/doc/html/rfc7489
