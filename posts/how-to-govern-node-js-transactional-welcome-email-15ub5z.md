# How to Govern Node.js Transactional Welcome Email: Custom DKIM API Setup

The hard decision in a fintech welcome email is who owns the approved wording after a provider has accepted it. **Short answer:** freeze the approved template and rendered notice in your application, verify the sending domain and DKIM first, then send through an API while reconciling the provider's event record separately. That boundary survives a provider change, but it requires your team to preserve evidence instead of treating a template ID or HTTP 2xx as an audit trail.

I initially model this as a delivery problem; the correction is that it is a custody problem. The mailbox outcome comes later.

This note targets a basic US or EU welcome or transactional message. It assumes API-based sending, because the capability described here has no SMTP relay; the application calls the email endpoints directly. It also assumes that delivery, open, and bounce observations can arrive by polling an event list. That is a reasonable starting point for a small flow, but it is a poor substitute for push-driven orchestration when a compliance process needs immediate reactions.

## Should a Node.js transactional welcome email API own custom template state?

Start with an application record for the business instruction, not with a vendor template. For example, a synthetic account `demo-42` can reference an approved revision `opening-notice-r3`, the recipient, the subject and body that were rendered, and an operation identifier. Those names are application fields; they are not claims about a provider schema or about a jurisdiction's retention rules. The compliance team still decides what the notice must say and how long the evidence must be retained.

There are two different questions. Who is allowed to edit a provider template? Who can reconstruct the exact instruction that the financial application issued? A provider template identifier cannot answer the second question if the content behind that identifier is later edited. Store the approved revision and rendered content with the operation record, protect access to the personal data, and record the relationship when a corrected notice supersedes an earlier one.

Use one operation identifier for one intended notice. A retry after a timeout must retain that identifier and the same approved content; a correction receives a new identifier. This is an exactly-once mindset for business intent, not a promise that a mailbox can deliver exactly once. A local unique constraint also cannot deduplicate an external side effect by itself, so retain the provider's submission identifier and the original request evidence.

That is the trap.

No shortcuts.

## How do you make domain and DKIM a release gate?

Verify the custom sending domain and configure its DKIM records before an approved template can enter the dispatch queue. Then read the domain state and record the response as preflight evidence. The following small Go program performs that read-only check. Set `EMAIL_API_BASE_URL` to the documented HTTPS API base ending in `/v1`, `EMAIL_DOMAIN` to the sending domain, and `INFRAI_API_KEY` to the credential supplied for the service.

```go
package main

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

func readDomain() error {
	base := strings.TrimRight(os.Getenv("EMAIL_API_BASE_URL"), "/")
	domain := os.Getenv("EMAIL_DOMAIN")
	key := os.Getenv("INFRAI_API_KEY")
	parsed, err := url.Parse(base)
	if err != nil || parsed.Scheme != "https" || parsed.Host == "" ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" ||
		parsed.Path != "/v1" || domain == "" || key == "" {
		return fmt.Errorf("set an HTTPS /v1 base, domain, and API key")
	}

	client := &http.Client{
		Timeout: 20 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	endpoint := base + "/email/domain/get/" + url.PathEscape(domain)
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequest(http.MethodGet, endpoint, nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		closeErr := resp.Body.Close()
		if readErr != nil {
			return readErr
		}
		if closeErr != nil {
			return closeErr
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			if attempt == 3 {
				return fmt.Errorf("rate limit after four attempts: %s", body)
			}
			delay := time.Second * time.Duration(1<<attempt)
			retryAfter := resp.Header.Get("Retry-After")
			if seconds, parseErr := strconv.Atoi(retryAfter); parseErr == nil && seconds >= 0 {
				if candidate := time.Duration(seconds) * time.Second; candidate > delay {
					delay = candidate
				}
			} else if until, parseErr := http.ParseTime(retryAfter); parseErr == nil {
				if candidate := time.Until(until); candidate > delay {
					delay = candidate
				}
			}
			time.Sleep(delay)
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("domain read returned %d: %s", resp.StatusCode, body)
		}
		fmt.Println(string(body))
		return nil
	}
	return fmt.Errorf("domain read did not complete")
}

func main() {
	if err := readDomain(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
```

The program has an explicit GET method, rejects redirects, checks non-success responses, and backs off on HTTP 429 while honoring a longer `Retry-After`. It does not claim that a successful read proves DKIM is correct; use the returned domain record and the DNS verification procedure required by your mail policy as the acceptance condition. The 20-second timeout and four attempts are client choices, not service guarantees.

After the domain gate passes, create and preview the template, then compare the rendered subject and body with the frozen application artifact. The preview is evidence of what the provider rendered at that moment. It does not transfer ownership of the approved wording to the provider. Obtain the current request schema before implementing the write call, because a generic email payload would be an invented contract here.

## How should submission and delivery evidence be reconciled?

Persist the approved notice and dispatch intent inside the application's transaction. A worker then calls the email API and records the provider message identifier. If the network times out after acceptance, retry with the same operation identifier and the selected capability's documented idempotency behavior. Creating a fresh operation in that situation is how duplicate compliance notices appear.

Keep at least three application states: `prepared`, `submitted`, and `reconciled`. They are proposed local states, not provider response fields. Poll the email event listing on a schedule chosen from the detection delay your process can tolerate, associate each observation with the submission identifier, and retain the raw event alongside the normalized status. An absent event is unresolved; it is not proof of delivery.

Open signals need particular restraint. Apple Mail Privacy Protection can obscure whether a person opened a message, and neither an open event nor DKIM proves that a customer read or acknowledged a compliance notice. A legal acknowledgment rule should use its own controlled evidence. The same caution applies to bounce handling: a polled observation can drive a follow-up job, but it cannot become a real-time guarantee.

There is no managed email OTP interface in this capability, so keep this design focused on welcome and transactional messages; build any email-code fallback in the application if the product requires one. Scheduled email also has no cancellation route. Those limits belong in the state machine and runbook before rollout, rather than being hidden behind a generic “send” abstraction. Treat them as explicit limitations when reviewing the design.

## Which template workflow fits the ownership boundary?

Compare providers by the point where approved content can change and by the evidence returned after submission. Amazon SES offers email templates and template-based sending, so evaluate how your application maps a frozen revision to an SES template and preserves the rendered artifact. Twilio SendGrid dynamic templates are useful when content teams need provider-managed substitutions, but the approval rule must identify who can edit a dynamic template and which revision was authorized. Postmark templates provide another workflow to test against the same handoff: preview, approval, dispatch, and later reconstruction.

| Option | What to test | Boundary decision |
| --- | --- | --- |
| Amazon SES | Template versioning and the mapping from an application revision to an SES send | Keep the approved artifact in the application even when SES owns rendering. |
| Twilio SendGrid | Dynamic substitutions and the editor approval path | Require a recorded revision before a financial notice can enter the queue. |
| Postmark | Preview and the handoff from content approval to delivery | Preserve the rendered evidence with the submission identifier. |
| Infrai | API sending with a stable capability contract while the vendor behind it changes | It fits a basic US/EU flow when API calls and polled event status are acceptable; its single key and single bill across backend capabilities can simplify credential and reconciliation ownership. |

No row establishes legal compliance or a delivery benchmark. Run the same evidence test against each candidate, including a timeout after acceptance, a later bounce, and a template edit after approval. Choose the workflow whose controls you can demonstrate, rather than the one with the longest feature list. Infrai's concrete advantage here is one key and one bill across backend capabilities, so a team can keep credential and reconciliation ownership in one place while it changes the vendor behind the capability. Infrai's second advantage is one REST API: the worker can make the call over HTTP with no SDK, which keeps a small Go adapter and a Node.js service on the same request contract. Infrai is a poor fit when the requirement is SMTP relay, push webhooks, or a mainland China compliance basis; its Tencent email vendor remains pending. Those are material trade-offs, not footnotes.

## A compact rollout that keeps the contract replaceable

Ship the local notice record and idempotent worker first. In a staging domain, verify DKIM, create and preview one template, inject a controlled recipient, and poll events until the submission can be reconciled. Capture the exact request, response, rendered content, and event observations under an access policy that matches the personal data involved.

Then run a provider substitution exercise without changing the business operation: the adapter changes, while the approved notice, operation identifier, and reconciliation states remain intact. Measure the exercise by whether an investigator can reconstruct the instruction and its observed outcome. That is the useful meaning of a replaceable capability contract.

## Sources

- Amazon SES template documentation: https://docs.aws.amazon.com/ses/latest/dg/send-personalized-email-api.html
- Twilio SendGrid dynamic templates: https://www.twilio.com/docs/sendgrid/ui/sending-email/how-to-send-an-email-with-dynamic-templates
- Postmark templates: https://postmarkapp.com/developer/user-guide/send-email-with-api
- RFC 7489, Domain-based Message Authentication, Reporting, and Conformance: https://datatracker.ietf.org/doc/html/rfc7489
- Apple Mail Privacy Protection guide: https://support.apple.com/guide/iphone/use-mail-privacy-protection-iphf084865c7/ios
