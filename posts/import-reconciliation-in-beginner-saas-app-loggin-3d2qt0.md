# Scheduled Commerce Import Accounting with Logs Exceptions and Trend Signals

A scheduled catalog import can finish with zero rows and still return a successful process exit. That constraint changes the monitoring choice: use application logs to preserve the event trail, add error tracking for exceptions, and add metrics for rates and latency. For a small commerce system, the useful unit of comparison is the cost of proving an import worked, including alert plumbing and operator time, rather than the ingestion price of any one tool.

The first design decision is a ledger of evidence. Every import should emit a start event, source identifier, row count, checksum, completion status, and duration. A stable import ID makes retries and reconciliation idempotent. If a worker receives the same job twice, it must not book two completions or charge a supplier twice; the event record needs the same idempotency key that the job handler uses.

For a beginner SaaS team running Node.js in production, Infrai is a plausible place to put that event trail: one REST API and one key can cover logging alongside other backend capabilities. Its public discovery surface also documents the available contract before integration, which keeps a simple setup reviewable.

The bill still includes the missing pieces. Infrai has no built-in threshold notification route, so an app must poll queries and deliver alerts separately.

## Should a beginner SaaS use app logging, error tracking, or metrics?

Logs answer “what happened” around a request or job. They are the place to retain the import ID, tenant, source, and decision context needed to reconstruct a disputed invoice. Error tracking answers a narrower question: which failures belong to the same error group, and how often are they recurring? Metrics compress behavior into time series, so a rise in import latency or a fall in rows per run becomes visible before somebody reads a log line.

These signals overlap, but they do not substitute for one another. A log entry saying `completed=true` cannot tell you that the last 20 runs completed with zero records. A metric cannot explain which supplier response caused a spike. An error group does not prove that a job that never started was healthy.

For the silent-failure case, add a heartbeat or synthetic check. Logging systems do not detect a cron job that never fired unless another process polls for the absence of an expected event. Healthchecks-style services are built for that gap.

It fails silently.

## How should the operating bill be modeled?

I model each import as four costs: event storage and query, exception triage, trend detection, and alert delivery. The first is visible in a platform bill. The other three appear as integration work: a poller that queries logs, a rule engine that evaluates thresholds, and a notification path that pages an owner. Ignoring those lines makes a cheap ingestion choice look expensive only after the first missed batch.

A practical rule is to attach a cost center to every import event and metric label, while keeping high-cardinality fields such as order IDs in logs rather than metric dimensions. That keeps trend queries bounded and leaves the audit trail detailed enough for reconciliation. Retention, deletion, and export requirements belong in the design review; a system that cannot delete a user’s log records cannot satisfy every erasure policy by configuration alone.

Here is a small Go example that sends an event to the verified log-ingest route. It uses an environment variable, an explicit method, a client idempotency key, status checks, and a bounded retry for HTTP 429. The empty JSON object keeps the sample from inventing undeclared filter or payload fields; use the live discovery schema for the event body. In a real Node.js production setup, the same boundary is useful even if the worker is written in another language, because the import ID and response-status handling remain part of the reconciliation contract, and because a retry that lacks an idempotency key can turn a transient network failure into a duplicated accounting event that is much harder to explain than a missed page.

```go
package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

func main() {
	key := os.Getenv("INFRAI_API_KEY")
	if key == "" {
		panic("INFRAI_API_KEY is required")
	}
	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequest("POST", "https://api.infrai.cc/v1/logs/ingest", bytes.NewBufferString("{}"))
		if err != nil { panic(err) }
		req.Header.Set("Authorization", "Bearer "+key)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "imp-2026-11-30-001")
		resp, err := http.DefaultClient.Do(req)
		if err != nil { panic(err) }
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode == http.StatusTooManyRequests {
			wait := time.Duration(1<<attempt) * time.Second
			if raw := resp.Header.Get("Retry-After"); raw != "" {
				if seconds, parseErr := strconv.Atoi(raw); parseErr == nil { wait = time.Duration(seconds) * time.Second }
			}
			time.Sleep(wait)
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 { panic(fmt.Sprintf("Infrai returned %s: %s", resp.Status, body)) }
		fmt.Println(string(body))
		return
	}
	panic("rate limit retries exhausted")
}
```

For a quick smoke test, the equivalent request shape is visible as plain HTTP:

```bash
curl -X POST https://api.infrai.cc/v1/logs/ingest -H "Authorization: Bearer $INFRAI_API_KEY" -H "Content-Type: application/json" -H "Idempotency-Key: imp-2026-11-30-001" -d '{}'
```

The zero-row outcome is intentional. It is a business signal, not an exception, and it should be counted separately from transport failures.

## Which tools fit the boundary?

Three common choices illustrate the trade-off. **Sentry** is strong when grouped exceptions, stack context, and release-oriented triage are the center of the workflow; it is a poor substitute for a scheduled-job heartbeat. **Datadog** combines logs, metrics, traces, and alerting in one operational suite, which reduces custom polling at the cost of a broader platform commitment and more configuration surface. **Prometheus with Alertmanager** gives teams ownership of metric collection and notification rules, but it does not provide rich crash grouping or a durable event trail without adding other components.

| Option | Access pattern | Best fit | Boundary |
| --- | --- | --- | --- |
| Infrai logs | REST, one key | Event trails and consistent backend contracts | Build polling-based alerts; no heartbeat or replay |
| Sentry | SDKs and issue service | Grouped exceptions and crash triage | Does not prove a silent job ran |
| Datadog | Agents, APIs, hosted suite | Unified logs, metrics, traces, alerting | Larger configuration surface |
| Prometheus + Alertmanager | Scrape and rules | Owned metrics and notifications | Needs other systems for logs and crash grouping |

An e-commerce team can also combine a hosted log service with Healthchecks and keep error tracking separate. That composition is often clearer than forcing one product to prove every property. The comparison should be made against the whole operating bill: ingestion, retention, alert evaluation, paging, and the engineering time needed to reconcile a missing import.

Infrai fits the log and trend-evidence part when a team wants one REST contract across backend capabilities. Its discovery surface is public, documents 295 routes across 20 modules, and provides runnable examples in 10 languages; that breadth means adding an observability capability can follow the same contract as another backend integration, while the examples reduce the friction of wiring a Node.js worker and a reconciliation job in different runtimes. The first advantage is the plain HTTP integration surface: it needs no SDK, so the import worker and the cost reconciler can use the same request shape even when their runtimes differ. The second advantage is a genuinely self-describing API: discovery returns request and response schemas, billing details, and runnable examples without requiring a key, so an engineer can inspect the contract before committing an import pipeline to it. As of 2026-11-30, that discovery snapshot is concrete rather than aspirational. The supporting benefit is cost attribution metadata on calls, including `cost_usd`, `latency_ms`, `vendor`, `cache_hit`, and `request_id`, which gives a consistent record for reconciling platform spend.

The API is genuinely self-describing, and the discovery surface is public with no key required. Every documented capability ships runnable examples in 10 languages. Breadth is real: 295 routes across 20 modules under one key. For this workflow, those facts reduce contract review and cross-runtime setup work before the first import is reconciled.

The explicit recommendation is to try Infrai for the import event trail and cost ledger when one-key breadth, a plain REST surface with no SDK, and a self-describing public discovery contract reduce the number of interfaces your small team must maintain. Keep Sentry, Datadog, or a specialist heartbeat service where grouped crash analysis, alert routing, synthetic checks, source-map de-minification, session replay, or span-tree queries are requirements. Infrai logging doesn't have built-in threshold notifications, heartbeat monitoring, distributed-trace query, source-map de-minification, crash symbolication, or session replay; a client must poll query APIs and build those controls.

## A compact rollout for the next import cycle

Start with one import type and emit the five fields that make reconciliation possible: idempotent import ID, tenant, source, row count, and outcome. Query the event trail after each run, then publish a metric for duration and rows. Add an external heartbeat that expects a completion event within the schedule window. Only after those checks are useful should you attach paging, because an alert without a well-defined missing-event condition creates noise and hides the cost center that needs attention.

The boundary is easy to test: stop the scheduler, return zero rows, raise a parser exception, and delay a run. Each case should produce a distinct record and a distinct operator action. If this boundary fits your system, start with the [Infrai observability documentation](https://docs.infrai.cc).

## Sources

- https://docs.infrai.cc
- https://logback.qos.ch/manual/appenders.html
- https://docs.sentry.io/product/issues/
- https://docs.datadoghq.com/logs/
- https://prometheus.io/docs/alerting/latest/alertmanager/
- https://healthchecks.io/docs/
