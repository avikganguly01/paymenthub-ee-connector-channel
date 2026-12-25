# paymenthub-ee-connector-channel

The inbound API entry point of Mifos Payment Hub EE: it receives payment and transfer requests from channels and starts the Zeebe workflows that drive the rest of Payment Hub.

[![License](https://img.shields.io/badge/License-MPL--2.0-blue.svg)](LICENSE)

## What it does
- Exposes REST APIs for callers and channels to send payment requests (transfers, transactions, collections, party registration, validation, and more).
- Turns each incoming request into a new Zeebe (Camunda) workflow instance that orchestrates the payment end to end.
- Uses Spring MVC controllers to accept requests, and plain Java services to start the workflows.
- Picks the right workflow definition per tenant, so different deployments can run their own process.
- Includes a GSMA Mobile Money API surface for that standard's request formats.
- Serves an OpenAPI (Swagger) UI so the exposed APIs are easy to explore.

## How it fits into Payment Hub EE
This is the front door of Payment Hub. Other connectors (AMS, mojaloop, mpesa, and so on) wait for work handed to them by a running workflow. The channel connector is what actually starts those workflows: it takes a request from the outside, creates a Zeebe workflow instance, and from there the engine calls each connector in turn. Without it, nothing kicks off. It is the largest connector because it holds the API definitions and the services that map many request types onto their workflows.

## Tech stack
- Java 21
- Spring Boot 3.4
- Zeebe / Camunda client (workflow orchestration)
- Redis (via Spring Data Redis)
- Gradle build
- Depends on `paymenthub-ee-bom` for versions and `paymenthub-ee-core` for shared connector code

## Outgoing calls

The HTTP calls for lookups and biller validation ignore `http.proxyHost` and `javax.net.ssl.keyStore`. They wait 5 seconds to connect and 30 seconds for an answer, and are not sent again or redirected.

## Tokens
`GET /channel/transfer/{id}` asks the token service for a token, and so does `GET /channel/txnState/{id}` with `operations.auth-enabled`. The service's certificate must name the host in `rest.authorization.host`.

Channel no longer checks tokens itself. It refuses to start when `rest.authorization.enabled` is on and `rest.authorization.settings` lists paths.

## How a step fails
The job workers follow core's [How a step fails](https://github.com/avikganguly01/paymenthub-ee-core/blob/lite/README.md#how-a-step-fails). None has a failure branch, so a job that still fails stops for a person.

`call-transfer-API` is the one exception. It completes with `transferStarted` true or false (then with `transferFailureReason`), and stops for a person at once when it can't tell whether the transfer started.

## Operator calls

| Call | What channel does | What it answers | Served by |
|---|---|---|---|
| `POST /channel/job/resolve` | resolves the incident | 500, also when it worked | channel, and zeebe-ops |
| `POST /channel/transaction/{transactionId}/resolve` | nothing | 500 | zeebe-ops |
| `POST /channel/workflow/resolve` | nothing | 200 with an empty body | zeebe-ops |
| `POST /channel/workflow/{workflowInstanceKey}/cancel` | nothing | 200 with a `violations` body | zeebe-ops |

zeebe-ops is in `paymenthub-ee-data-pipeline`.

## For those who extended channel with Camel routes
Channel no longer uses Camel, and no longer listens on port 5000. A route or subclass of your own has to become a controller, service or job worker.

| Route | Replaced by |
|---|---|
| `direct:get-index` | `IndexApiController` |
| `direct:get-transfer-transaction-id` | `TransferStatusService` |
| `direct:get-txnState-correlationId` | `TxnStateService` |
| `direct:post-transfer` | `TransferService` |
| `direct:post-collection` | `CollectionService` |
| `direct:post-transaction-request` | `TransactionRequestService` |
| `direct:post-transaction-resolve` | `TransactionApiController` |
| `direct:post-party-registration` | `PartyRegistrationService` |
| `direct:post-job-resolve` | `OperatorService` |
| `direct:post-workflow-resolve` | `WorkflowApiController` |
| `direct:post-workflow-instanceKey-cancel` | `WorkflowApiController` |
| `direct:invoke-ack-workers` | `ZeebeWorkers` |
| `direct:post-validation-ams` | `BillerValidationService` |
| `direct:post-gsma-transaction` | `GsmaTransactionService` |
| `direct:post-gsma-transfer` | `GsmaPaymentService` |
| `direct:post-gsma-deposit` | `GsmaPaymentService` |
| `direct:get-channel-gsma` | nothing: no path reached it |
| `direct:post-gsma-payer-int-transfer` | nothing: no path reached it |
| `get-all-beneficiary`, port 5000 | nothing: it was a placeholder |
| `get-beneficiary`, port 5000 | nothing: it was a placeholder |
| `add-beneficiary`, port 5000 | nothing: it was a placeholder |
| `delete-beneficiary`, port 5000 | nothing: it was a placeholder |
| `post-sender-info` | nothing: never served |
| `verify-otp` | nothing: never served |
| `resend-otp` | nothing: never served |
| `post-beneficiary-details` | nothing: never served |

## Payee result messages
`send-payee-success-to-channel` sends a `transferResponse` message that says the deposit failed, and `send-payee-failure-to-channel` sends one that says it succeeded. No workflow in Mifos Gazelle uses these two job types. Check the direction before you use them in a workflow of your own.

A second message of the same job type for the same transaction within 30 seconds is dropped, and the job still completes.

## Branches
- `dev` is the active development branch — all PRs should target `dev`.
- `main` holds released versions.

## Repeating a request
These paths are checked for repeats:

- `X-CorrelationID` is required (`redis.idempotency.apiList`): `/channel/transfer`, `/channel/collection`, `/channel/gsma/transaction`, `/channel/transactionRequest`.
- `X-CorrelationID` is optional (`redis.idempotency.optional-header-api-list`, default `/channel/gsma/transfer,/channel/gsma/deposit`; an empty value switches this check off). If a path is also in `apiList`, the header is required there. A client that leaves out `X-CorrelationID` on the two GSMA paths can pay twice. A blank header counts as left out.

With `security.jws.enable=true` nothing is checked for repeats: core's signature set-up switches channel's check off, so a repeat starts a second payment.

A client that sends the same ID for different payments gets the first payment's answer, and the later payments do not start.

With the shipped key format, an ID counts per tenant and per path. What a repeat gets depends on how the first request went:

| The first request | A repeat with the same ID |
|---|---|
| is still running | 409, nothing starts |
| succeeded | the first answer with `X-Idempotent-Replay: true`, nothing starts. The body of the repeat is not compared |
| got a 4xx other than 406 (nothing was started) | handled as a new request |
| got a 406 (the `Accept` header leaves out JSON) or a 5xx, such as a 503 or 504 from Zeebe (the payment may have started) | 409, nothing starts |

A success is remembered for 30 days (`redis.cacheRetencyDuration`). After a 406 or 5xx the ID stays blocked for 24 hours (`redis.idempotency.pendingTimeout`). After these times a repeat starts a new payment, so check whether the first one ran before you send it again.

If Redis cannot be reached, a checked request gets 500 and nothing starts. Send it again. If it then gets 409, Redis had kept the ID and nothing was started: use a new ID.

With `redis.idempotency.enabled=false` nothing is checked.
With `redis.idempotency.store=memory` each running copy keeps its own IDs, so two copies each accept the same ID once. The IDs are lost when the service restarts, and the oldest one is dropped when 100,000 are held. A repeat of a lost ID starts a new payment.

## Contributing
See [contributing.md](contributing.md), our [Code of Conduct](CODE_OF_CONDUCT.md) and the [security policy](security.md).
