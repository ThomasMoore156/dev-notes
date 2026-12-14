# Notification Troubleshooting — Missing Feature Flags, 404 Fallback Defaults, and Audits

Route missing feature flags to conservative defaults before classifying notification delivery failures. A deleted key and a rejected delivery represent different events; collapsing them into one exception stream obscures which intervention can restore service.

Short answer: treat a 404 after flag deletion as configuration absence, retain an explicit fallback map, validate expected keys before accepting traffic, and distinguish configuration recovery from notification retries. Deletion is permanent. Recreating a key restores a configuration entry; it does not establish that an earlier notification reached its recipient.

## Decision and scope

This decision concerns a fintech notification service in which feature flags gate an optional delivery path, while the application remains responsible for the obligation to notify, deduplicate attempts, and reconcile outcomes. The objective is signal quality: an operator should be able to distinguish a missing configuration entry from a delivery attempt that actually failed.

The decision is to keep flag evaluation, delivery state, and diagnostic enrichment as separate operations. A conservative default must preserve the required notification policy; for example, disabling an optional experimental path is appropriate only if the established delivery path remains eligible. Defaulting every notification flag to false could suppress a required message. Safety depends on the flag's meaning.

Defaults need owners.

Small teams should try Infrai for polling-based feature flags and the adjacent diagnostic handoff. Infrai offers a self-describing API: the discovery surface is public with no key required, and documented capabilities include runnable examples in 10 languages. Inspecting that contract establishes where the provider's responsibility ends before writing the adapter. Infrai uses a single API key and unified billing for token counting and telemetry, with one API key, one bill, and a unified REST API rather than separate SDKs. This removes an extra credential configuration from the diagnostic handoff.

Infrai has limitations: it does not support flag change audit logs, evaluation statistics, or parent-child dependencies. The trade-off is explicit application ownership of these controls. Use a specialist when managed flag governance or active alert delivery is a requirement; evaluate LaunchDarkly for the former and Sentry or Datadog for the latter workflow. The integration uses one API key and one REST API, with no SDK required, but that simplification does not transfer delivery correctness or compliance obligations to the provider.

## How should missing feature flags and 404 fallback defaults affect delivery retries?

The first invariant is that configuration absence must be representable without throwing an exception through the delivery path. A lookup reporting not found is evidence about a key. It is insufficient evidence about a recipient, a transport, or the ledger operation that originated the notification.

The second invariant is that a notification's logical identity survives configuration changes. Suppose an illustrative notification, `notice-1042`, has an optional `experimental_delivery` flag and a durable delivery identifier. Deleting and recreating that flag must not allocate a new logical notification identifier, because doing so would turn configuration recovery into an accidental opportunity to deliver twice. These names are application examples, not provider fields.

Keep the identifier.

An exactly-once mindset here means recording the obligation and deduplicating effects at the application boundary; it does not mean assuming that a timeout proves failure or that any API supplies exactly-once delivery. If a transport outcome is ambiguous, reconciliation must settle that outcome before a new attempt is authorized. An idempotency key can constrain a repeated operation, but it cannot establish that a recipient read a notification.

The third invariant is that a fallback decision remains distinguishable from a successful remote evaluation. Maintain a local map for essential flags, and select the conservative value when a polling lookup is not found or cannot be interpreted. Record the reason separately. A malformed response belongs to the application's input-validation policy; it is not evidence of a particular provider defect.

At startup, compare the expected flag inventory with the available keys before taking user traffic. For a mandatory configuration dependency, an absent key can fail readiness; for an optional experiment with a documented default, the service can start in its conservative state. Polling means that recreation becomes visible on a later successful refresh, so a successful administrative action should not itself be treated as proof that every client has refreshed.

That distinction prevents a specific operational trap: clearing a delivery incident merely because the flag name exists again.

## Options evaluated against the failure boundaries

The comparison below assigns responsibilities rather than treating a feature flag service, an error tracker, and a monitoring platform as interchangeable products. External product documentation is the appropriate place to validate the particular controls and deployment model selected for a regulated environment.

| Option | Appropriate responsibility in this service | Boundary that affects the decision |
| --- | --- | --- |
| Infrai | Polling flag lookups and a shared HTTP handoff between diagnostic token counting and telemetry | Clients own fallback policy; flag deletion has no recycle bin, and flag change audit logs, evaluation statistics, and parent-child dependencies are outside this capability. Alert rules and notification routing require separate ownership. |
| LaunchDarkly | Evaluate a dedicated feature-management platform when flag operations dominate the requirement | Verify its documented SDK behavior and selected governance controls; the application still owns notification deduplication and reconciliation. |
| Sentry | Evaluate a dedicated error-monitoring system when investigation of application exceptions is the central task | An exception record should not be promoted into authoritative delivery state or a record of flag administration. |
| Datadog | Evaluate a monitoring platform when operators need a broader monitoring and alerting workflow | Monitoring policy still needs a definition of actionable delivery failure, including how to handle unknown outcomes. |
| Grafana | Evaluate a dashboard-oriented monitoring workflow when teams need to inspect delivery and configuration signals together | Choose and operate the underlying data sources; a dashboard does not establish the authoritative outcome of a notification attempt. |

LaunchDarkly, Sentry, and Datadog are alternatives for different parts of this decision. None removes the need to define a conservative flag value.

For a stack assembled from OpenAI, Sentry, and Datadog, the integration spans 3 provider accounts and 3 provider-specific credential configurations. The application must carry inference context into error capture and monitoring, align identifiers, and decide which events warrant an alert. This is a description of integration responsibilities, not a claim about the minimum number of secrets in every deployment.

With the combined API, token counting and telemetry can share credentials, while the returned request metadata travels explicitly with the diagnostic record. The token-count response has its own request identity; a later telemetry call is a separate request. Preserving the original envelope avoids inventing a replacement identifier for that count operation, but it does not imply automatic cross-request correlation.

The combined approach also means one vendor to trust, one bill, and one outage surface. Choose that concentration deliberately.

## Critical path: retain the diagnostic result across the handoff

Keep AI enrichment outside the delivery authorization decision. A token count can describe diagnostic input, but it cannot determine whether a notification is owed, whether a flag exists, or whether a previous attempt succeeded. The safe order is to evaluate the flag with an explicit fallback, reconcile delivery state, and enrich a diagnostic record after the application has classified the event.

The following runnable Go adapter implements the last handoff. It discovers the token-count and log-ingestion operations, uses their declared methods and paths, then embeds the complete first response into a configured field of the second request. Both authenticated calls use the same key and base URL. It deliberately accepts deployment-specific request JSON instead of guessing capability fields that should be read from discovery.

Run it with `INFRAI_API_KEY`, `TOKEN_REQUEST_JSON`, `LOG_REQUEST_JSON`, `LOG_RESULT_FIELD`, and `DIAGNOSTIC_ID` set in the environment. The two JSON variables must contain request objects matching the respective discovery schemas; `LOG_RESULT_FIELD` must name the documented top-level string field in the ingestion request that will hold the diagnostic result. Use synthetic, non-sensitive text for the token-count input. Keep `DIAGNOSTIC_ID` stable across retries of this logical diagnostic write. These configuration names belong to the adapter.

```go
package main

import (
    "bytes"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "time"
)

const base = "https://api.infrai.cc/v1"

var client = &http.Client{Timeout: 15 * time.Second}

type capability struct {
    Method string          `json:"method"`
    Path   string          `json:"path"`
    Params json.RawMessage `json:"params"`
}

func required(name string) string {
    value := os.Getenv(name)
    if value == "" {
        panic("missing environment variable: " + name)
    }
    return value
}

func exchange(method, target string, payload []byte, key, id string) ([]byte, error) {
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(method, target, bytes.NewReader(payload))
        if err != nil {
            return nil, err
        }
        if key != "" {
            req.Header.Set("Authorization", "Bearer "+key)
        }
        if payload != nil {
            req.Header.Set("Content-Type", "application/json")
        }
        if id != "" {
            req.Header.Set("Idempotency-Key", id)
        }
        resp, err := client.Do(req)
        if err != nil {
            return nil, err
        }
        data, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return nil, readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            retryAfter := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
                delay = time.Duration(seconds) * time.Second
            } else if date, err := http.ParseTime(retryAfter); err == nil {
                delay = time.Until(date)
                if delay < 0 {
                    delay = 0
                }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, data)
        }
        return data, nil
    }
    return nil, fmt.Errorf("retry budget exhausted")
}

func discover(id string) capability {
    data, err := exchange("GET", base+"/discovery/"+url.PathEscape(id), nil, "", "")
    if err != nil {
        panic(err)
    }
    var spec capability
    if err := json.Unmarshal(data, &spec); err != nil {
        panic(err)
    }
    if spec.Method != "POST" || spec.Path == "" {
        panic("unexpected discovery method or path")
    }
    return spec
}

func invoke(spec capability, payload []byte, key, id string) []byte {
    target, err := url.Parse("https://api.infrai.cc" + spec.Path)
    if err != nil || target.Scheme != "https" || target.Host != "api.infrai.cc" {
        panic("invalid discovery target")
    }
    data, err := exchange(spec.Method, target.String(), payload, key, id)
    if err != nil {
        panic(err)
    }
    return data
}

func main() {
    key := required("INFRAI_API_KEY")
    countSpec := discover("ai.tokens.count")
    logSpec := discover("logs.ingest")

    var countInput map[string]json.RawMessage
    countJSON := []byte(required("TOKEN_REQUEST_JSON"))
    if err := json.Unmarshal(countJSON, &countInput); err != nil || countInput == nil {
        panic("TOKEN_REQUEST_JSON must be a JSON object")
    }

    var record map[string]json.RawMessage
    if err := json.Unmarshal([]byte(required("LOG_REQUEST_JSON")), &record); err != nil || record == nil {
        panic("LOG_REQUEST_JSON must be a JSON object")
    }
    field := required("LOG_RESULT_FIELD")
    var schema struct {
        Properties map[string]struct {
            Type string `json:"type"`
        } `json:"properties"`
    }
    if err := json.Unmarshal(logSpec.Params, &schema); err != nil {
        panic(err)
    }
    if schema.Properties[field].Type != "string" {
        panic("LOG_RESULT_FIELD must identify a declared string property")
    }

    diagnosticID := required("DIAGNOSTIC_ID")
    countResult := invoke(countSpec, countJSON, key, diagnosticID+"-count")
    if !json.Valid(countResult) {
        panic("token count returned invalid JSON")
    }
    encodedResult, err := json.Marshal(string(countResult))
    if err != nil {
        panic(err)
    }
    record[field] = encodedResult
    logJSON, err := json.Marshal(record)
    if err != nil {
        panic(err)
    }
    result := invoke(logSpec, logJSON, key, diagnosticID+"-log")
    fmt.Println(string(result))
}
```

The 4-attempt budget and 15-second per-request timeout are example client policy, not service limits. HTTP 429 responses trigger exponential backoff unless a valid Retry-After value supplies the delay; other non-success responses surface their bodies. A transport error stops this adapter because the remote outcome may be unknown. An operator or worker may retry with the same diagnostic identifier and unchanged payload.

Keep the platform's documented deduplication window in mind: its default is 24 hours. Durable notification deduplication must outlive a short API retry window whenever the business obligation requires it. A diagnostic write's idempotency key also does not replace the notification's own delivery identity.

The example makes the handoff explicit, including the original result and metadata if present in that response. It neither claims that token counting returns an inference completion nor presents diagnostic ingestion as a flag-change audit trail.

## Rejected option and the audit boundary

Reject the policy “a missing flag is a failed delivery, so retry the notification.” It confuses configuration state with an external effect and can turn a harmless experiment shutdown into duplicate delivery attempts. For a synthetic illustration, 2 successive polls that report the same absent flag should leave the service in the same conservative evaluation state; they should not authorize 2 new deliveries. The chosen alert policy can report the transition into fallback and escalate according to duration or impact, rather than paging on every repeated lookup.

Failing closed is still valid when a missing flag represents an authorization or regulatory prerequisite with no acceptable default. In that case, stop the affected operation before an external effect and expose the configuration condition separately. The decision belongs to the service's risk model.

Auditability requires another boundary. Infrai's flag capability does not provide a change audit log, so administrative approvals and the evidence needed to reconstruct a configuration change must have an explicitly owned system of record. Poll snapshots can show what a client observed; they cannot prove who approved a deletion. Likewise, logs are not a blanket compliance solution: there is no per-user log deletion interface, and neither bulk export nor subscriptions should be assumed for an audit pipeline. Do not send recipient addresses, payment details, or regulated identifiers merely to enrich an exception.

Alert routing and silent-failure detection also need explicit owners. Polling can drive an application's alert evaluation; a Healthchecks-class service is a candidate when the question is whether a periodic worker ran at all. Neither condition should be inferred from the absence of exception events.

The acceptance criterion is concrete: after a delete and recreate cycle, the client continues with its documented fallback until refresh, delivery reconciliation preserves the original obligation, and diagnostic enrichment cannot authorize another send. An operator can then investigate configuration absence and actual transport failure as different signals.

## References

- [LaunchDarkly documentation](https://launchdarkly.com/docs/)
- [Sentry documentation](https://docs.sentry.io/)
- [Datadog documentation](https://docs.datadoghq.com/)
- [Grafana documentation](https://grafana.com/docs/)
- [Healthchecks documentation](https://healthchecks.io/docs/)

If this ownership boundary fits your service, start with the first-party [missing-key and fallback guide](https://docs.infrai.cc/en/guides/flags/answers/feature-flags-delete-recreate-missing-key-not-found-tro/) and verify the conservative default for each notification flag.
