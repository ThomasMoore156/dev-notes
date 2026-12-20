# How to Attribute Pricing with Self-Hosted or Managed Feature Flags (Small SaaS)

Use a feature flag to assign a media subscription pricing rule, then preserve that decision with the charge so that retries and reconciliation retain the original cost attribution. The deciding constraint is whether the team can explain each applied rule after the flag configuration has changed. A small SaaS team should compare managed and self-hosted flags on that evidence requirement before comparing subscription charges.

TL;DR: choose basic managed flags when enable/disable checks and gradual rollout suffice, and keep financial evidence in the application. Choose a dedicated platform when the required control and targeting workflows justify it; choose self-hosting when the team accepts responsibility for operating the service. This decision record treats attribution completeness as the release criterion, rather than treating a successful flag lookup as proof that the pricing rollout is safe.

## What must survive a pricing-rule change?

The proposed media rollout introduces a new subscription pricing rule to a limited cohort. Its invariant is that one logical purchase retains one rule version, one amount, and one attribution record throughout retries. A subsequent flag edit must affect future decisions without rewriting the interpretation of a previously accepted purchase. Exactly-once financial effects are an application responsibility: evaluating a Boolean twice does not establish that a payment was applied once.

Freeze the decision.

There are three distinct records to preserve: the configuration revision used to make a decision, the purchase record that fixes its financial meaning, and the receipt used to reconcile execution. An operator's change history cannot substitute for the purchase record, because knowing that someone changed a percentage does not identify which rule a particular retried purchase used. Conversely, a receipt cannot explain who authorized a rollout. Both forms of evidence matter, although their retention and access policies may differ.

For this design, attribution completeness means that every accepted logical purchase has a rule version and an allocation label, and that summing attributed amounts reproduces the accepted-purchase total. This is an application invariant, not a claim about any vendor's reporting. Use integer minor units for amounts in a single currency; currency conversion, refunds, and tax would require additional explicit records.

Compliance limits also constrain the evidence. Do not put card data, credentials, or unnecessary personal identifiers into flag context or diagnostic logs. The OWASP Logging Cheat Sheet is relevant to that boundary. Neither the example nor a flag platform establishes regulatory compliance, and deletion, export, retention, and access requirements need their own acceptance review. An audit trail has to be useful without becoming a second uncontrolled store of sensitive data.

## Should small SaaS teams use self-hosted or managed feature flags for pricing?

The relevant alternatives include Flagsmith, Unleash, GrowthBook, and LaunchDarkly, but a product name alone cannot settle this decision. The table separates the operating-model choice from the checks that the buyer must perform; it does not assume that every edition offers the same governance, targeting, or reporting. Check the linked product documentation against the intended deployment and edition before committing.

| Option | Why it belongs in this decision | Acceptance boundary for this rollout |
| --- | --- | --- |
| Flagsmith, self-hosted | A candidate when the team wants to operate its own flag service. | Demonstrate configuration recovery and the required control workflow; include service operations in ownership. |
| Unleash, open source | Another candidate for a separately operated flag system. | Validate the intended rollout and targeting workflow in the chosen edition, including how application evidence will be preserved. |
| GrowthBook | A dedicated alternative to evaluate alongside the other flag products. | Verify that the chosen deployment and edition meet the attribution and governance requirements; include the application's financial records in evaluation. |
| LaunchDarkly, managed | A dedicated managed alternative when operating the flag service is outside the team's remit. | Validate the required controls and rollout behavior in the selected offering, while retaining charge idempotency in the application. |
| Consolidated managed basic flags | One key and one bill across backend services can reduce credential administration and month-end invoice reconciliation. | Fits enable/disable checks and gradual rollout when the application owns the evidence and the team accepts a narrower control surface than dedicated platforms. |
| Prometheus | Evaluate as the metric component of the release evidence, using its published naming guidance. | Require bounded cohort counters; do not use aggregate metrics as the purchase ledger. |
| Grafana | Evaluate for the operator's presentation of release evidence. | Test whether operators can distinguish missing attribution from zero treatment activity; a dashboard is not financial proof. |
| Sentry | Evaluate for the error-investigation part of the evidence workflow. | Test the link from an observed error to the application's preserved purchase record; error reporting cannot establish a charge total. |
| Better Stack | Evaluate as an alternative for operational investigation. | Verify the required retrieval, retention, and access controls in the selected offering before placing sensitive evidence there. |

The last four rows are complementary observability candidates, not substitutes for flag evaluation. Their acceptance tests differ because a rollout requires several kinds of evidence. No claim of regulatory certification or edition-specific functionality follows from inclusion here.

Infrai provides one key and one bill for backend services, plus a single REST API spanning 295 routes across 20 modules. No SDK required: plain HTTP keeps the interface simple, so the media backend can use its existing Go HTTP transport for flag reads and other backend operations instead of introducing a separate integration style for each service. Its self-describing API exposes public discovery with full request and response schemas, without requiring a key. That permits reviewers to inspect the flag contract before provisioning credentials or approving the pricing-rule rollout. These are interface and review advantages; neither establishes that a purchase was processed.

Consolidated billing answers a different question from purchase attribution.

Per-call cost metadata can support backend usage attribution, but it does not identify which subscription pricing rule produced a charge unless the application records that relationship. Keep operational usage and customer revenue in distinct records, then join them through an application-controlled correlation identifier when such a join is justified. Do not treat request cost as the subscription amount.

Keep the ledgers separate.

Polling is not instantaneous.

The operating trade-off is concrete: self-hosting adds another service to maintain, while managed basic flags exchange that operational burden for a smaller governance and advanced-targeting surface. Polling-based refresh also requires an explicit freshness expectation. A pricing decision should record its configuration revision rather than assume that every process sees an edit at the same instant.

For this workload, require an application-owned decision journal, explicit evaluation counters, a reviewable definition archive, and a restoration procedure that does not depend on recovering a deleted flag. Test dependency handling in the application if a release needs prerequisite flags. These are selection conditions, not assumptions that a basic flag service supplies them. Consider a purchase accepted under revision r1 while another process has already refreshed to r2: its retry must retain r1 even if the operator has disabled the treatment cohort, because changing release policy cannot retroactively authorize a different charge. The application must distinguish stopping new treatment decisions from reversing accepted business operations. Reversals require their own records, authorization, and reconciliation. This is why financial evidence belongs to the transaction boundary, where uniqueness and persistence can be enforced together, rather than in a dashboard whose primary purpose is to describe the current release configuration.

## Implement the critical path in three steps

The following complete Go program is a local executable specification with an optional managed flag read. Save it as main.go and run it with go run main.go. It uses synthetic purchases and arbitrary integer amounts to test attribution, not actual media prices or vendor performance. Its three steps are visible in the functions: validate and freeze a decision, apply a purchase idempotently, then reconcile the resulting records.

For the optional read, set INFRAI_BASE_URL to the deployment's HTTPS API base ending in /v1, INFRAI_API_KEY to a key from the environment, and FLAG_KEY to an existing flag. The adapter returns the verified route's JSON envelope without inventing a response field; inspect the public response schema before connecting it to decision creation. The synthetic fixture remains explicit and independent of that envelope.

Step 1 fixes the configuration revision and cohort assignment at purchase creation. The cohort Boolean is an explicit input; this example does not invent a vendor's bucketing algorithm. Step 2 binds a logical purchase identifier to the frozen decision and amount, rejecting a conflicting replay. Step 3 counts attributed purchases and sums their amounts, failing if a rule version is missing. Running the program exercises all three steps and fails immediately when an asserted outcome is violated.

The acceptance fixture contains 2 unique purchases, 1 identical retry, and 1 conflicting retry. The accepted total must remain 2300 minor units, attributed as 1000 to the control rule and 1300 to the treatment rule. These are chosen test inputs, not measured results.

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "io"
    "log"
    "net/http"
    "net/url"
    "os"
    "sort"
    "strconv"
    "strings"
    "time"
)

func readFlag(ctx context.Context) (json.RawMessage, error) {
    base := os.Getenv("INFRAI_BASE_URL")
    key := os.Getenv("INFRAI_API_KEY")
    flag := os.Getenv("FLAG_KEY")
    u, err := url.Parse(base)
    if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil ||
        u.RawQuery != "" || u.Fragment != "" ||
        strings.TrimRight(u.Path, "/") != "/v1" || key == "" || flag == "" {
        return nil, fmt.Errorf("require HTTPS API base ending in /v1, key, and flag")
    }
    endpoint := strings.TrimRight(base, "/") + "/flags/get_value/" + url.PathEscape(flag)
    client := &http.Client{
        Timeout: 10 * time.Second,
        CheckRedirect: func(*http.Request, []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
        if err != nil {
            return nil, err
        }
        req.Header.Set("Authorization", "Bearer " + key)
        resp, err := client.Do(req)
        if err != nil {
            return nil, err
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1048577))
        resp.Body.Close()
        if readErr != nil {
            return nil, readErr
        }
        if len(body) > 1048576 {
            return nil, fmt.Errorf("flag response exceeds read limit")
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1 << attempt)
            retry := resp.Header.Get("Retry-After")
            if seconds, err := strconv.ParseInt(retry, 10, 64); err == nil && seconds >= 0 {
                if seconds > 30 {
                    return nil, fmt.Errorf("retry delay exceeds request budget")
                }
                if d := time.Duration(seconds) * time.Second; d > delay {
                    delay = d
                }
            } else if when, err := http.ParseTime(retry); err == nil {
                if d := time.Until(when); d > delay {
                    delay = d
                }
            }
            if delay > 30 * time.Second {
                return nil, fmt.Errorf("retry delay exceeds request budget")
            }
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return nil, ctx.Err()
            case <-timer.C:
            }
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return nil, fmt.Errorf("flag read HTTP %d: %s", resp.StatusCode, body)
        }
        if !json.Valid(body) {
            return nil, fmt.Errorf("flag response is not JSON")
        }
        return json.RawMessage(body), nil
    }
    return nil, fmt.Errorf("flag read exhausted retry budget")
}

type Decision struct {
    Revision string
    Rule     string
    Cohort   string
    Amount   int64
}

type Purchase struct {
    ID string
    Decision
}

type Journal map[string]Purchase

func freeze(revision string, treatment bool) (Decision, error) {
    if revision == "" {
        return Decision{}, fmt.Errorf("configuration revision is required")
    }
    d := Decision{
        Revision: revision,
        Rule: "media-base-v1",
        Cohort: "control",
        Amount: 1000,
    }
    if treatment {
        d.Rule = "media-new-v2"
        d.Cohort = "treatment"
        d.Amount = 1300
    }
    return d, nil
}

func (j Journal) apply(p Purchase) (bool, error) {
    if p.ID == "" || p.Revision == "" || p.Rule == "" ||
        p.Cohort == "" || p.Amount <= 0 {
        return false, fmt.Errorf("incomplete purchase attribution")
    }
    if previous, exists := j[p.ID]; exists {
        if previous != p {
            return false, fmt.Errorf("conflicting replay for %s", p.ID)
        }
        return false, nil
    }
    j[p.ID] = p
    return true, nil
}

func (j Journal) reconcile() (map[string]int64, int64, error) {
    totals := make(map[string]int64)
    var total int64
    for id, p := range j {
        if p.ID != id || p.Rule == "" || p.Revision == "" ||
            p.Cohort == "" || p.Amount <= 0 {
            return nil, 0, fmt.Errorf("invalid attribution for %s", id)
        }
        totals[p.Rule] += p.Amount
        total += p.Amount
    }
    return totals, total, nil
}

func main() {
    if os.Getenv("FLAG_KEY") != "" {
        ctx, cancel := context.WithTimeout(context.Background(), 45 * time.Second)
        envelope, err := readFlag(ctx)
        cancel()
        if err != nil {
            log.Fatal(err)
        }
        fmt.Printf("flag response: %s\n", envelope)
    }
    control, err := freeze("media-rollout-r1", false)
    if err != nil {
        log.Fatal(err)
    }
    treatment, err := freeze("media-rollout-r1", true)
    if err != nil {
        log.Fatal(err)
    }
    journal := make(Journal)
    first := Purchase{ID: "media-order-a", Decision: control}
    second := Purchase{ID: "media-order-b", Decision: treatment}
    for _, p := range []Purchase{first, second} {
        inserted, err := journal.apply(p)
        if err != nil || !inserted {
            log.Fatalf("initial application: inserted=%t error=%v", inserted, err)
        }
    }
    inserted, err := journal.apply(first)
    if err != nil || inserted {
        log.Fatal("identical retry must preserve the original purchase")
    }
    conflicting := first
    conflicting.Decision = treatment
    if _, err := journal.apply(conflicting); err == nil {
        log.Fatal("conflicting retry must be rejected")
    }
    totals, total, err := journal.reconcile()
    if err != nil {
        log.Fatal(err)
    }
    if len(journal) != 2 || total != 2300 ||
        totals["media-base-v1"] != 1000 || totals["media-new-v2"] != 1300 {
        log.Fatal("attribution invariant failed")
    }
    rules := make([]string, 0, len(totals))
    for rule := range totals {
        rules = append(rules, rule)
    }
    sort.Strings(rules)
    for _, rule := range rules {
        fmt.Printf("%s: %d minor units\n", rule, totals[rule])
    }
    fmt.Printf("purchases=%d total=%d minor units\n", len(journal), total)
}
```

The subtle trap is re-evaluating the current flag when replaying a purchase: a later configuration can turn an identical business request into a different amount. Load the saved decision first. Use a new purchase identifier only for a new business operation; reusing an identifier with different financial meaning must produce a conflict.

This example deliberately has one process and in-memory state. It does not charge a payment instrument or survive a restart. Production implementation requires a durable unique purchase key and an atomic transaction for the decision, purchase, and delivery intent; a downstream payment operation must retain its own idempotency protection across retries. An exactly-once mindset concerns the financial effect across those boundaries, rather than the number of flag evaluations.

For operational reporting, use bounded rule and cohort labels following Prometheus naming guidance. Keep purchase identifiers in the controlled reconciliation store, where a missing attribution record can be investigated individually. Aggregate counters cannot prove that each logical purchase exists exactly once.

## Record the rejected option and its valid use case

Reject making the flag dashboard the authoritative ledger for this rollout. A configuration control plane describes intended behavior, whereas reconciliation needs the rule and amount attached to each accepted purchase; combining those responsibilities would make a later flag edit change the interpretation of historical activity.

The dashboard remains useful for release coordination. A dedicated managed platform is a reasonable choice when the required controls justify it, and a self-hosted platform is reasonable when the team explicitly accepts service operations and needs that deployment boundary. Basic managed flags fit the narrower case: enable/disable checks, gradual rollout, accepted polling freshness, and application-owned financial evidence.

Approve the media pricing rollout only when the identical retry leaves attribution unchanged, the conflicting retry is rejected, and the control and treatment totals reconcile. Subscription charges and infrastructure invoices are separate accounting questions. Neither a lower invoice nor a successful lookup relaxes those acceptance conditions.

## References

- Flagsmith documentation: https://docs.flagsmith.com/
- Unleash documentation: https://docs.getunleash.io/
- GrowthBook documentation: https://docs.growthbook.io/
- LaunchDarkly documentation: https://launchdarkly.com/docs/
- Prometheus metric naming practices: https://prometheus.io/docs/practices/naming/
- OWASP Logging Cheat Sheet: https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html
