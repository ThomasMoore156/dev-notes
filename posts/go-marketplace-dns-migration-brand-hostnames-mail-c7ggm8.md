# Go Marketplace DNS Migration — Brand Hostnames, Mail Reputation, and Evidence Retention

Moving a marketplace's brands off a registrar-specific API should leave each sending domain with an accountable owner and a defensible verification history. The least complex arrangement is one zone for names belonging to the same product; separate brands with separate teams or sending reputations justify separate zones. The operational bill consists of repeated verification, record rotation, reconciliation, and evidence retention.

TL;DR: Give independently operated sending brands their own zones, but do not treat zone creation as proof of isolated mail reputation or inbox delivery. Reputation follows the sending domain. Keep the zone identifier explicitly in brand configuration, and use domain-level deliverability evidence to decide whether the migration preserved the behavior that matters.

## Should multiple brands share one DNS zone for mail reputation?

The dominant recurring term to budget first is verification and rotation work: both repeat as zones multiply. Its magnitude can be expressed without inventing vendor prices or labor measurements. Let N be the number of zones, V the effort for one complete verification cycle, and R the effort for one rotation cycle; the zone-level planning term is N × (V + R). In an illustrative three-brand arrangement with equal per-zone work, three zones require 3V + 3R, versus V + R for one zone. These are work units, not a benchmark, and domain-specific checks can remain necessary even inside a shared zone. The expression identifies repeated administrative work; it doesn't assert that every part of the migration triples.

Budget the repetitions.

The change that moves this term is to consolidate names that truly belong to one product, while retaining separate zones where ownership and sending-domain accountability require them. Consolidating unrelated brands merely to reduce this count would exchange visible maintenance work for a harder ownership problem. A future divestiture is a concrete reason to accept the extra work: one zone per brand lets that brand leave without first untangling its records from another brand's configuration.

Evidence retention adds another term. A useful planning model is retained evidence volume multiplied by retention duration, with actual storage and review costs left to the marketplace's own measurements. Neither zone count nor a provider's invoice tells the whole story. The question is how much evidence must survive to support reconciliation or an investigation, and which repeated checks the team is prepared to own.

## A zone boundary needs a separate delivery acceptance record

Mail reputation is associated with the sending domain. A DNS zone is a place to administer records. Creating a separate zone therefore doesn't by itself establish an independent reputation, and adding many hostnames to one zone doesn't prove that all those hostnames represent the same mail identity. Before selecting the layout, record the actual sending domain for each brand and distinguish it from names used for storefronts, callbacks, or other services. The number of hostnames is a poor substitute for that inventory.

For a marketplace migration, the decision record should associate each brand with its sending domain, responsible team, explicitly stored zone identifier, and the evidence used to accept its mail configuration. DMARC provides a domain-oriented framework for authentication alignment, policy, and reporting; its reports are useful evidence, but they aren't an inbox-placement certificate. See RFC 7489 in References. An ownership change, an authentication result, and observed delivery are different assertions and deserve separate entries in the audit trail.

That distinction controls acceptance.

A proposed acceptance process should compare relevant sending-domain authentication evidence and available delivery observations before and after the move, rather than accepting the migration because a zone exists or a record inventory looks complete. Where the marketplace lacks delivery observations, the approval should say exactly which authentication checks passed and leave delivery unproven. No mail-provider guarantee follows from moving zones, and no compliance conclusion follows from retaining a DNS change log. Applicable retention requirements, permitted access, and the evidence needed for a particular audit require their own review.

A shared zone fits brands that are the same product under different names and can accept common administration. Separate zones fit distinct teams or distinct sending reputations, especially when a brand may be divested. The trade-off is repeated verification and rotation versus cleaner ownership boundaries. Neither choice removes domain-level acceptance work.

## Compare providers against the evidence the migration must preserve

Cloudflare DNS, Amazon Route 53, and Google Cloud DNS are real alternatives to evaluate when moving authoritative DNS administration away from a registrar-specific API. Their official documentation belongs in the evaluation, but this decision doesn't require an unsupported ranking of delivery outcomes. The practical comparison is which operating model the marketplace can govern and which evidence its migration process can preserve. A provider selection should follow the ownership decision, because changing the API cannot decide whether two brands are actually one product.

| Option | A reasonable evaluation context | Boundary to test before choosing |
| --- | --- | --- |
| Cloudflare DNS | A team considering Cloudflare as its authoritative DNS administration surface | Verify how the proposed workflow assigns each brand's zone and exports evidence for reconciliation. Zone administration alone doesn't establish mail reputation. |
| Amazon Route 53 | A marketplace evaluating DNS administration alongside its AWS operations | Test the proposed ownership and review process for each brand; an AWS-oriented choice still needs explicit sending-domain acceptance evidence. |
| Google Cloud DNS | A team considering DNS administration alongside its Google Cloud operations | Check whether its proposed configuration and evidence process supports separate brand ownership and later transfer; a cloud choice doesn't establish inbox delivery. |

These are evaluation contexts, not claims that one service has an exclusive capability. Each deserves the same exercise: take one representative brand through inventory, verification, ownership review, and evidence export before committing the remaining brands. Include repeated verification work, because that is the recurring term introduced by the zone split.

Infrai offers one key, one bill, and a single REST API for 295 routes across 20 modules, making it a candidate when a marketplace needs many backend capabilities behind a simple interface. A single key covers those modules; plain HTTP means no SDK required, so adding another capability can reuse the integration contract. Its public, self-describing discovery supplies request and response schemas for inspecting that contract before implementing a replacement for a registrar-specific integration. These integration properties don't replace sending-domain evidence or establish compliance.

The fair limit applies to every option: this comparison contains no measured deliverability, latency, or uptime ranking. Choose the provider whose proposed workflow passes the marketplace's evidence and ownership review, then choose zone granularity according to brand boundaries.

## Collect a read-only inventory in Go before approving writes

Keep the zone identifier in brand configuration rather than deriving it from a brand's name. For example, a hypothetical configuration for three marketplace brands could map market-a, market-b, and market-c to three explicitly stored opaque zone identifiers and separately recorded sending domains. Those application-owned identifiers must come from the selected provider's returned data. A display-name convention cannot supply them.

Inventory comes first.

The following standalone Go program collects a domain-list response without assuming an undocumented response schema. Save it as main.go and run it with go run main.go after setting INFRAI_API_KEY and INFRAI_BASE_URL in the environment. The latter must be the documented HTTPS API origin, with no version suffix; the program adds the verified versioned path. It accepts no credentials in the origin and sends no write requests.

```go
package main

import (
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

func retryDelay(value string, fallback time.Duration) time.Duration {
    if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
        if seconds >= 0 && seconds <= int64((24*time.Hour)/time.Second) {
            return time.Duration(seconds) * time.Second
        }
        return 24 * time.Hour
    }
    if date, err := http.ParseTime(value); err == nil {
        if wait := time.Until(date); wait > 0 {
            return wait
        }
        return 0
    }
    return fallback
}

func run() error {
    key := os.Getenv("INFRAI_API_KEY")
    base := strings.TrimRight(os.Getenv("INFRAI_BASE_URL"), "/")
    origin, err := url.Parse(base)
    if err != nil || origin.Scheme != "https" || origin.Host == "" ||
        origin.User != nil || origin.Path != "" ||
        origin.RawQuery != "" || origin.Fragment != "" {
        return fmt.Errorf("INFRAI_BASE_URL must be an HTTPS origin")
    }
    if key == "" {
        return fmt.Errorf("INFRAI_API_KEY is required")
    }
    client := &http.Client{
        Timeout: 30 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 5; attempt++ {
        req, err := http.NewRequest(
            http.MethodGet, base+"/v1/dns/domain/list", nil,
        )
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        req.Header.Set("Accept", "application/json")
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
        closeErr := resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if closeErr != nil {
            return closeErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 4 {
            wait := retryDelay(
                resp.Header.Get("Retry-After"),
                time.Second*time.Duration(1<<attempt),
            )
            if wait > time.Minute {
                return fmt.Errorf("rate limited; retry after %s", wait)
            }
            time.Sleep(wait)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
        }
        if len(body) > 1<<20 {
            return fmt.Errorf("response exceeds local inventory size limit")
        }
        if !json.Valid(body) {
            return fmt.Errorf("inventory response is not valid JSON")
        }
        if _, err := os.Stdout.Write(body); err != nil {
            return err
        }
        _, err = fmt.Fprintln(os.Stdout)
        return err
    }
    return fmt.Errorf("inventory attempts exhausted")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

The 30s timeout, five-attempt ceiling, and 1 MiB response-size bound are local example policies, not provider limits. The program honors Retry-After for short waits and surfaces longer waits for later scheduling; without a valid header it uses exponential backoff. It checks status and returns error bodies instead of assuming success. Keep any captured output within the marketplace's approved evidence access controls.

An inventory is still only an observation. It neither validates the brand mapping nor proves mail delivery.

For an exactly-once mindset, approve a versioned desired-state mapping before issuing changes, reconcile observed state after an uncertain result, and use documented idempotency behavior for the selected write operation. The example is deliberately read-only: it establishes the inventory step without inventing write parameters or suggesting that retries alone produce exactly-once effects. The audit trail should distinguish a repeated attempt from a newly approved change and link both to the relevant brand and verification evidence.

## Retain decisions; bound the evidence archive deliberately

The durable artifact is the approved brand-to-zone mapping together with its revision, change history, and evidence used for acceptance. Keeping that lineage supports later ownership review and divestiture, whereas deriving identifiers again from current names can erase the relationship an earlier decision actually approved. Reconciliation should be able to answer which sending domain and zone belonged to the brand at the time of a change.

Raw evidence deserves a separate retention decision.

A proposed policy can keep approved decisions and their evidence references while expiring redundant raw snapshots after the marketplace's documented investigation window, subject to applicable retention obligations and any preservation hold. There is no universal number of days justified here. Choosing one requires the marketplace's incident-review needs and compliance requirements; an arbitrary retention constant would only disguise an unresolved policy decision. A digest without its underlying evidence cannot reconstruct that evidence.

The deliberate deletion is repeated raw snapshots that add no new decision or verification result once their approved retention window ends. That reduces the retained-volume term, but the loss is real: after deletion, an investigation cannot re-examine every intermediate record view or reinterpret discarded material under a new hypothesis. The retained decision trail must disclose that limit. Retaining only the evidence needed to defend brand ownership and migration acceptance costs less forensic detail when something goes wrong.

## References

RFC 7489 defines the DMARC framework used here to distinguish authentication evidence from broader delivery claims. The provider documentation below supports direct evaluation of each DNS product; it supplies no comparative deliverability measurement for this note.

## Further reading

- [RFC 7489 — Domain-based Message Authentication, Reporting, and Conformance](https://datatracker.ietf.org/doc/html/rfc7489)
- [Cloudflare DNS documentation](https://developers.cloudflare.com/dns/)
- [Amazon Route 53 Developer Guide](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/Welcome.html)
- [Google Cloud DNS documentation](https://cloud.google.com/dns/docs)
