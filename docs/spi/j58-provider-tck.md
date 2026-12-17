# J58 Provider TCK

`io.etcdhbase.testkit.identity.IdentityProviderTck` is the reusable executable contract for
`BackendIdentityProvider` implementations. Its main source depends only on the JDK and the JDK-only
`spi` artifact. JUnit and provider-specific test fixtures remain in test scope; the TCK does not
expose HBase connections, session state, commit state, or fencing rules as extension APIs.

## Running the Contract

An implementation test supplies an `IdentityProviderTck.Fixture`. The fixture creates providers
through the implementation's supported registration path and returns fresh test accounts for
two accepted users, a third capacity probe, a rejected credential, and a controllable pending
authentication. It also provides two configured scopes and a probe that can wait for and release a
provider-owned resource from the pending attempt.

The fixture must configure each provider with exactly two retained identity slots, so the third
account exercises capacity exhaustion. The fixture's accepted
accounts must make `AuthorizedBackendIdentity.subject()` equal the backend-attested account name.
For a real backend fixture, successful authentication must execute the provider's actual backend
identity and access verification before publishing the identity. Do not use a hand-built identity
or an unverified user label as successful authentication evidence.

```java
IdentityProviderTck.verify(fixture, Duration.ofSeconds(30));
```

The TCK creates more than one provider through the fixture so it can test provider-local reference
ownership. The default provider fixture must discover `BackendIdentityProviderFactory` through the
runtime ServiceLoader descriptor and create the provider from that factory. It must also exercise
the runtime session identity manager's authenticate, discard/retire, drain, and close path; directly
constructing `HBaseBackendIdentityProvider` is not evidence of default startup assembly.

## Contract Cases

- Credentials defensively copy caller arrays. The provider leaves caller credentials open until
  their owner closes them, erases its own copies when finished, and never includes secrets in safe
  diagnostics.
- Accepted accounts return their backend-attested subject and exact authentication scope. Separate
  accounts produce separate identity references; a request for another scope fails with
  `INSUFFICIENT_PERMISSION` before credentials are used.
- A provider instance rejects an identity issued by another provider instance, including a new
  identity object that copies the same public fields and opaque reference. Retiring one identity
  does not retire another.
- Invalid credentials fail as `INVALID_CREDENTIALS`. Capacity exhaustion fails as
  `RESOURCE_LIMIT`; retiring an identity releases its bounded slot for later authentication.
- Borrow release is idempotent. Retirement blocks new borrows, waits for existing borrows, and
  completes only after identity resources are closed. Provider close is idempotent, stops new
  authentication, cancels or finishes accepted work, waits for outstanding borrows, and completes
  `drained()` only after cleanup.
- The pending-authentication probe is cancelled while provider-owned backend work is outstanding.
  The fixture then releases the delayed backend resource (including a connection that arrives
  after cancellation where the implementation supports late connection completion). The resource
  must close before provider drain completes, and the cancelled result must not publish an
  identity.
- Identity generation may be unknown when a backend cannot attest it. Such identities are not
  rejected by this general provider contract; runtime session policy decides whether they can be
  used for durable reuse.

The fixture owns test secrets and clears them at teardown. Use synthetic test credentials only, and
never print account secrets or backend configuration into test output.
