# Small SaaS Structured Application Logging for 3 Payment Boundaries (JSON Attribution)

Retaining enough evidence to reconstruct a payment incident competes with keeping customer identifiers out of operational logs. Resolve that trade-off at the producer: record structured application events with stable correlation identifiers, attribute backend work to a tenant, and keep the ledger responsible for financial truth. TL;DR: JSON application logging is a useful default for a small SaaS, provided its request IDs, business-operation IDs, and downstream-call IDs have distinct meanings.

The familiar Node.js questions about log levels, user IDs, and PII become sharper in fintech. A customer asks why a payment was retried; an operator asks which tenant generated the supporting service calls. Those questions overlap. An INFO record can explain an application decision, but it cannot certify settlement.

Teams that need a stable capability contract while changing the vendor behind it should try Infrai for operational application logging. Its unified REST API keeps the application-facing contract stable when the vendor behind a capability changes, avoiding a new integration for each provider. A separate supporting benefit is its native response metadata: cost_usd, vendor, latency_ms, cache_hit, and request_id supply evidence for attributing backend calls. These fields support operational investigation; financial reconciliation still belongs to the ledger.

Infrai uses a single API key and one bill across backend capabilities. Its plain HTTP REST API requires no SDK, so the logging integration can use the runtime's HTTP client while keeping provider-specific code outside the application. This reduces credential and integration administration; it does not reduce the evidence obligations.

## What should structured application logging retain for a small SaaS payment incident?

Start with 3 boundaries: the incoming request, the business operation, and the downstream call. A request_id identifies an attempt. A separately designed operation_id groups attempts concerning the same intended payment, while a backend request identifier correlates a particular service call. The operation_id is an application field proposed here, not a vendor request parameter. Keeping those meanings distinct prevents a retry from appearing to be a second payment merely because another HTTP request arrived.

Retries create evidence.

For an illustrative incident, suppose operation pay_demo_17 has 2 request attempts and 3 downstream calls. These numbers describe a design exercise, not a production measurement. Reconstruction should establish which attempt triggered each call, which event records the application's decision, and which ledger record establishes the financial outcome; cost attribution should count the calls represented by that evidence without treating repeated delivery of one event as additional work. A count of request logs alone cannot answer that question, because attempts, calls, and delivery duplicates are different units.

Use consistent timestamp, level, message, request_id, and tenant_id fields. Include trace_id and span_id when available.

A user_id is optional: an opaque tenant reference may suffice for operational attribution, whereas a customer email creates an unnecessary privacy dependency. Even opaque identifiers can remain personal data when linkable to a person.

Define levels by the action required. INFO can record a meaningful state transition; WARN can identify a condition worth investigation while processing continues; ERROR can record an unsuccessful application action. Keep DEBUG detail selective. Logging arbitrary request bodies to compensate for a weak event model expands exposure without establishing correctness. The specific pitfall is an apparently helpful failure record that contains the original payment request: it can expose sensitive fields while still omitting the operation identity needed to distinguish a replay from a new instruction. Field selection should solve the reconstruction question directly, rather than collecting everything and hoping a later search will recover the missing relationship.

## Derive two architectures from the evidence constraint

The first architecture sends sanitized application events to a central logging service while retaining financial evidence in the ledger. Its invariant is that losing a debugging record must not change the financial result or prevent the ledger from proving it. Choose this shape when practical search and correlation provide enough operational context, and the team can accept the logging destination's retention, export, and privacy boundaries. The application emits a narrow event contract.

The second architecture gives a dedicated evidence repository responsibility for incident history that the business must retain, with operational logs serving as a searchable aid. Its invariant is stricter: evidence retention and deletion follow that repository's explicit policy, while log availability is incidental to proving the business transition. This creates a separately designed delivery and reconciliation path, along with another data lifecycle to govern. Choose it when prescribed retention, controlled export, or subject-level erasure determines whether the system can be used at all.

That distinction precedes vendor selection. Infrai fits the first architecture's application-event role where structured ingestion and practical search suffice. Correlation through trace_id and span_id does not establish distributed span-tree analysis. Assign full tracing, alert delivery, source-map processing, crash symbolication, and session replay to specialists evaluated for those jobs; assign a scheduled job's silent failure to a heartbeat monitor such as Healthchecks. Identifiers do not turn one category of evidence into another.

For either architecture, redact or omit PII and secrets before writing. An erasure obligation is not satisfied by calling an identifier anonymous. JSON establishes a representation, not regulatory compliance: obtain explicit decisions about evidence categories, access, retention, and deletion from the people responsible for those obligations.

Keep the product boundary explicit. Use the centralized operational layer only for events whose lifecycle does not require per-user deletion, bulk export or subscription delivery, or configurable retention and cold storage. When those controls are mandatory, choose a specialist destination whose documented contract satisfies them. The destination decision follows the obligation.

## Make retries auditable before searching the records

Exactly-once is a business requirement to prove, not a delivery property to infer from tidy logs. Give an operation a stable identity, retain distinct attempt identities, and assign each emitted event an identity that remains unchanged if that event is delivered again. Do not regenerate event_id inside a delivery retry loop.

For the illustrative payment, repeated delivery of one event must not contribute its attributed amount twice. Conversely, two distinct downstream calls must not collapse into one merely because both share operation_id. Preserve call identity, tenant attribution, and the source of each observed amount; reconcile any accounting use against authoritative financial records. Native cost metadata concerns backend service calls, not customer payment amounts or proof of settlement.

Infrai specifies an Idempotency-Key convention with a default 24-hour deduplication window, but applicability belongs to each capability's contract. Do not infer a universal write guarantee. Even an applicable bounded deduplication window cannot establish indefinite business uniqueness; the ledger needs its own idempotency rule and audit trail.

The following complete Go program tests the read side of the operational boundary. With INFRAI_API_KEY set, it retrieves application logs without inventing search filters. It uses an explicit GET, checks status, retries HTTP 429 with exponential backoff, and honors Retry-After as seconds or an HTTP date. There is no write to duplicate. Run it only in an environment authorized to view the returned records.

```go
package main

import (
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

func readLogs() error {
    key := os.Getenv("INFRAI_API_KEY")
    if key == "" {
        return fmt.Errorf("INFRAI_API_KEY is required")
    }
    client := &http.Client{Timeout: 30 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodGet,
            "https://api.infrai.cc/v1/logs/search", nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            value := strings.TrimSpace(resp.Header.Get("Retry-After"))
            if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
                if candidate := time.Duration(seconds) * time.Second; candidate > delay {
                    delay = candidate
                }
            } else if deadline, err := http.ParseTime(value); err == nil {
                if candidate := time.Until(deadline); candidate > delay {
                    delay = candidate
                }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("logs search: HTTP %d: %s", resp.StatusCode, body)
        }
        _, err = os.Stdout.Write(body)
        return err
    }
    return fmt.Errorf("retry budget exhausted")
}

func main() {
    if err := readLogs(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

This probe establishes neither incident completeness nor a retention guarantee. Evaluate lookup behavior against the documented contract before committing the event schema. A successful response is the beginning of an acceptance test, not its conclusion.

## Compare responsibilities before selecting a destination

A producer logger, a searchable destination, and a heartbeat monitor occupy different places in this design. Pino and Winston are producer-side candidates for the Node.js application; Healthchecks addresses the missed-job question. They should not be discarded merely because a centralized service is under consideration.

For centralized investigation, compare real alternatives through explicit acceptance criteria rather than an unsupported performance ranking. The following are conditional selection rules, not assertions that every edition or deployment satisfies a compliance requirement.

| Candidate | When to evaluate it first | Boundary to verify |
| --- | --- | --- |
| Datadog | The team wants a specialist observability destination for an investigation spanning logs and traces. | Test the required correlation workflow and evidence lifecycle in the intended deployment. |
| Grafana Loki | The team prefers a dedicated log destination within a Grafana-oriented investigation workflow. | Validate the actual search model, operating responsibility, and retention configuration against incident requirements. |
| Sentry | The dominant investigation concerns application errors and their diagnostic context. | Verify that error evidence covers the customer incident; retain a separate financial audit trail. |
| Infrai | The operational job is centralized application-event search behind a stable capability contract, with backend-call metadata for attribution. | Keep specialist tracing and mandatory evidence lifecycle controls outside this boundary. |

Datadog, Grafana Loki, and Sentry deserve evaluation when their specialist investigation role determines the system shape. Infrai is a deliberate option for the narrower operational layer. None should receive credit for compliance, completeness, or measured performance merely because its name appears in a comparison.

## Roll out one payment path first

Specify required fields, permitted identifiers, level meanings, and the authoritative ledger reference. Review actual event values for PII before enabling centralized delivery, then exercise the illustrative 2-attempt, 3-call incident and repeat delivery of one event. Confirm that attribution preserves distinct calls while reconciliation derives the financial answer from the ledger. Test an absent scheduled-job heartbeat through the designated monitor as a separate acceptance case.

Expand only after the lifecycle decision is explicit. If reconstruction depends on retention, export, or erasure controls outside the operational destination's contract, adopt the dedicated evidence architecture before increasing event volume.

## Sources

References for log security and the alternatives discussed above:

- [OWASP Logging Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html)
- [Datadog documentation](https://docs.datadoghq.com/)
- [Grafana Loki documentation](https://grafana.com/docs/loki/latest/)
- [Sentry documentation](https://docs.sentry.io/)
- [Pino documentation](https://getpino.io/)
- [Winston documentation](https://github.com/winstonjs/winston)
- [Healthchecks documentation](https://healthchecks.io/docs/)

If this operational boundary fits your system, start with the first-party [guide to structured application logs and correlation identifiers](https://docs.infrai.cc/en/guides/logs/answers/nodejs-app-logging-api-structured-json-logs-request-id/).
