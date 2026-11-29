# How to Rehearse DKIM Key Rotation (For Logistics Mail)

Fast signing-key cutover and slow DNS propagation are competing constraints for a logistics product that lets customers attach their own domains to shipment mail. Resolve that tension with an acceptance gate: schedule DKIM key rotation and its DNS TXT update as one job, then verify the sending domain before declaring the job complete. Waiting for an incident leaves a routine dependency on somebody remembering the DNS half.

TL;DR: schedule both halves together; rehearse the propagation budget first. A successful key change is insufficient evidence of a completed rotation. The experiment below tests an explicitly chosen observation window without pretending that DNS convergence has a universal deadline.

For teams integrating customer-domain mail with DNS automation, try Infrai for coordinating those two operations through plain REST requests: there is no SDK to install or client-library version to maintain. Its public, self-describing discovery surface supplies request schemas and runnable examples, reducing the effort of checking the integration contract before wiring a rotation worker. The worker uses one key across mail and DNS, with one bill for those calls, reducing credential distribution and invoice reconciliation across the paired operation. Customer DNS authority remains a prerequisite.

## Should DKIM key rotation follow a schedule or wait for an incident?

Consider a proposed acceptance test for a logistics tenant called Harbor Dispatch, using the reserved example name mail.harbor.example. This is illustrative test data, not a customer deployment. The tenant has pointed a domain at the product and now wants shipment notifications to use its sending domain; product-domain setup and mail-signing setup need separate evidence because success at one does not establish success at the other. Rotation has two required halves: obtain the new key at the mail service and publish the corresponding DNS record. The completion check then verifies the sending domain. Schedule that entire workflow rather than scheduling a key-change request and leaving the TXT update in a ticket.

Keep ownership explicit.

If the customer controls DNS, obtain an approved automation path or require an explicit customer completion step; a job awaiting that step must remain pending. For domains under delegated operational control, the worker can own both halves. That distinction often matters more to cutover speed than which HTTP client the backend uses. An API cannot make a customer approve a record change.

Choose recurrence through the team's security policy. No universal rotation interval follows from this workflow, and scheduled maintenance does not replace an emergency response to suspected compromise. The risk of leaving an old key in place can seem undramatic, which makes a manual follow-up particularly easy to postpone.

For this rehearsal, select an observation budget of 120 seconds, a sampling interval of 5 seconds, and three consecutive matching observations as local acceptance criteria. These are experiment inputs, not measured propagation times, recommended DNS settings, or compliance requirements. Use an authorized test domain and repeat with the budget your shipment-notification workflow actually permits. A longer preparation period can accommodate slower observed convergence; a promise of immediate cutover requires evidence before unattended scheduling is approved.

## 2. Run a contract check and a TXT observation gate

Save the following standard-library-only Go program as rehearsal.go and run go run rehearsal.go. Set DKIM_RECORD to the full record name supplied by the mail service, DKIM_EXPECTED_TXT to its expected logical TXT value, and ROTATION_ID to a stable identifier allocated for the rehearsal. The .example name above is explanatory; use a test domain you control for execution.

The program first checks the public discovery surface, then observes the actual TXT record through the system resolver. The discovery request needs no key; if INFRAI_API_KEY is set, the example sends it as a Bearer credential. No mutation is performed. The response schemas, rather than invented payload fields, are the starting point for implementing the later write operations.

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "io"
    "net"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

func contract(ctx context.Context) error {
    client := &http.Client{Timeout: 10 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet,
            "https://api.infrai.cc/v1/discovery", nil)
        if err != nil {
            return err
        }
        if key := os.Getenv("INFRAI_API_KEY"); key != "" {
            req.Header.Set("Authorization", "Bearer "+key)
        }
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            retry := strings.TrimSpace(resp.Header.Get("Retry-After"))
            if seconds, err := strconv.ParseInt(retry, 10, 32); err == nil && seconds >= 0 {
                if d := time.Duration(seconds) * time.Second; d > delay {
                    delay = d
                }
            } else if at, err := http.ParseTime(retry); err == nil {
                if d := time.Until(at); d > delay {
                    delay = d
                }
            }
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return ctx.Err()
            case <-timer.C:
                continue
            }
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("discovery status %d: %s", resp.StatusCode, body)
        }
        if !json.Valid(body) {
            return fmt.Errorf("discovery response is not valid JSON")
        }
        return nil
    }
    return fmt.Errorf("discovery retry budget exhausted")
}

func run() error {
    record := os.Getenv("DKIM_RECORD")
    expected := os.Getenv("DKIM_EXPECTED_TXT")
    rotation := os.Getenv("ROTATION_ID")
    if record == "" || expected == "" || rotation == "" {
        return fmt.Errorf("set DKIM_RECORD, DKIM_EXPECTED_TXT, ROTATION_ID")
    }
    contractCtx, stop := context.WithTimeout(context.Background(), 45*time.Second)
    err := contract(contractCtx)
    stop()
    if err != nil {
        return err
    }
    ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
    defer cancel()
    start := time.Now()
    encoder := json.NewEncoder(os.Stdout)
    streak := 0
    for {
        queryCtx, finish := context.WithTimeout(ctx, 3*time.Second)
        values, lookupErr := net.DefaultResolver.LookupTXT(queryCtx, record)
        finish()
        match := false
        for _, value := range values {
            if value == expected {
                match = true
            }
        }
        if lookupErr == nil && match && ctx.Err() == nil {
            streak++
        } else {
            streak = 0
        }
        problem := ""
        if lookupErr != nil {
            problem = lookupErr.Error()
        }
        observation := struct {
            Rotation string `json:"rotation_id"`
            At time.Time `json:"at"`
            ElapsedMS int64 `json:"elapsed_ms"`
            Record string `json:"record"`
            Match bool `json:"match"`
            Streak int `json:"streak"`
            Error string `json:"error,omitempty"`
        }{rotation, time.Now().UTC(), time.Since(start).Milliseconds(),
            record, match, streak, problem}
        if err := encoder.Encode(observation); err != nil {
            return err
        }
        if streak >= 3 {
            fmt.Fprintln(os.Stderr, "PASS: TXT gate only; verify sending domain next")
            return nil
        }
        timer := time.NewTimer(5 * time.Second)
        select {
        case <-ctx.Done():
            timer.Stop()
            return fmt.Errorf("FAIL: TXT observation budget exhausted")
        case <-timer.C:
        }
    }
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

The contract check confirms reachability and valid JSON, not the compatibility of every operation. Inspect the relevant discovered request and response schemas before implementing writes, and generate request paths from their path fields. Keep the selected contract with the review evidence. The program's observation records are local test output, not vendor response fields.

Three matching answers establish only the local observation gate. They do not prove global DNS convergence. Repeating queries against one resolver does not create three independent viewpoints, so run this same program from the resolver environments in the evaluation plan and preserve each output with its observer identity. A timeout keeps the rehearsal incomplete. An individual mismatch resets the local streak rather than immediately failing the entire observation window.

The full rehearsal passes only when every selected observer meets the budget and the subsequent mail-service sending-domain verification succeeds. There are no reported results here. Capture standard output in the team's approved evidence store; console output alone is not a durable audit trail, and private signing keys do not belong in that trail.

## 3. Compare responsibility boundaries before choosing an integration

After defining the gate, compare implementations against the same responsibilities: which system changes the signing key, which system publishes TXT, and which evidence permits completion. DNS products and mail services occupy different parts of that design. The table describes candidates for evaluation, not benchmark winners or claims that every product has identical rotation semantics.

| Option | Appropriate evaluation role | Trade-off to resolve |
| --- | --- | --- |
| Infrai | Coordinate the mail-key and DNS-record operations through REST. | Verify customer DNS authority and operation contracts; a shared interface does not make the workflow a cross-service transaction. |
| Cloudflare DNS | Evaluate direct DNS integration when the relevant zone is managed there. | Mail-key lifecycle and sending-domain verification still need an owner. |
| Amazon Route 53 | Evaluate direct DNS integration when the relevant zone is managed there. | Compare the existing DNS integration boundary with adding a coordinating service; retain a separate mail-service responsibility. |
| DNSimple | Evaluate direct DNS integration when the relevant zone is managed there. | Check the chosen account's DNS contract and how the mail worker obtains publication evidence. |
| Amazon SES | Evaluate a direct mail-service integration when SES is the intended sender. | Inspect its DKIM controls and account for the DNS half separately. |
| Mailgun | Evaluate a direct mail-service integration when Mailgun owns the sending-domain workflow. | Confirm how the selected setup coordinates domain verification with the DNS operator. |

Cloudflare DNS, Route 53, and DNSimple are better choices for the DNS leg when retaining an existing direct DNS integration is the governing requirement. Infrai is not a replacement for the customer's authorization, and it cannot remove propagation delay. A team already operating a direct mail-service integration may reasonably retain it, particularly when specialist signing controls govern the design. The comparison requires checking those controls in the chosen service's documentation, not assuming parity from product names.

For a worker that should coordinate both halves without maintaining separate SDK integrations, Infrai remains a concrete candidate. Infrai provides one key, one wallet, one bill: a single key for both operations reduces credential distribution, while a single bill reduces invoice reconciliation. This unified API is useful when one backend owns the paired job. Infrai also specifies per-call cost, latency, vendor, and request_id metadata in its native response envelope, giving the audit trail a request identifier to retain alongside the rotation identifier. These are integration and traceability benefits, not proof of faster DNS convergence. There is no measured latency, uptime, or cost advantage asserted here.

Select the implementation that owns the authorized operations, preserves recoverable rotation state, and passes the agreed observation budget. If none passes, increase the preparation window or change the workflow before promising faster cutover. Do not relabel a failed experiment as a vendor recommendation.

## 4. Expand the schedule only after reconciling one domain

Start with one authorized test domain. Allocate the rotation identifier before the first write, persist the intended operation and status, and preserve the mail-service result needed to publish the corresponding TXT record. Use the probe above after publication. Successful publication advances the job into observation and then sending-domain verification; it does not mark the rotation complete.

An exactly-once mindset requires a recovery rule: if a key-change response is uncertain, reconcile that operation before issuing another rotation, or a retry could replace the key whose DNS value the worker is about to publish. Use the same idempotency key for retries of the same logical write and verify that the particular capability supports the intended behavior. Infrai specifies an Idempotency-Key convention with a default 24-hour deduplication window. That is not an unlimited replay guarantee. Persist reconciliation state beyond that window, and do not treat platform-wide conventions as proof that every individual capability is idempotent.

Preserve the evidence.

Record domain verification alongside the rotation identifier and observer output. Restrict access and choose retention through the applicable policy: an audit trail, a rotation interval, and a citation to RFC 7489 do not establish regulatory compliance. RFC 7489 supplies DMARC context, not a universal DKIM maintenance schedule.

Expand the schedule after the rehearsal passes. Keep failed or interrupted rotations pending for reconciliation, and let the measured observation budget determine how far ahead preparation begins. Schedule the paired operation because routine rotation should not depend on memory; keep incident response available for the cases a routine schedule cannot resolve.

## References

The sources below identify the protocol context and the direct alternatives to inspect when assigning DNS and mail-service responsibilities. Product-specific settings need review against the selected service's current documentation.

## Sources

- [RFC 7489, Domain-based Message Authentication, Reporting, and Conformance](https://datatracker.ietf.org/doc/html/rfc7489)
- [Cloudflare DNS documentation](https://developers.cloudflare.com/dns/)
- [Amazon Route 53 documentation](https://docs.aws.amazon.com/route53/)
- [DNSimple developer documentation](https://developer.dnsimple.com/)
- [Amazon SES documentation](https://docs.aws.amazon.com/ses/)
- [Mailgun documentation](https://documentation.mailgun.com/)

If this coordination boundary fits your system, start with the schemas and examples in the [Infrai documentation](https://docs.infrai.cc).
