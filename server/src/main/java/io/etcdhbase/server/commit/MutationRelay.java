package io.etcdhbase.server.commit;

import io.etcdhbase.core.commit.CommitControlStore;
import io.etcdhbase.core.commit.CommitState;
import io.etcdhbase.core.commit.ControlSnapshot;
import io.etcdhbase.core.commit.MutationForwardRequest;
import io.etcdhbase.core.commit.OwnerForwarding;
import io.etcdhbase.core.error.BackendFailure;
import io.etcdhbase.core.error.CompletionFailures;
import io.etcdhbase.core.kv.KvFailure;
import io.etcdhbase.core.lease.LeaseFailure;
import io.etcdhbase.core.request.RequestScope;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/** Reads the authoritative owner and forwards at most once; a post-send failure remains unknown. */
public final class MutationRelay {
  private static final int MAX_PRE_SEND_OWNER_RELOCATIONS = 1;
  private static final Consumer<String> NO_DIAGNOSTIC = ignored -> { };

  public sealed interface Result permits KnownResult, KnownRejection, SemanticRejection, LeaseRejection, ResultUnknown {}
  public record KnownResult(byte[] responseBytes) implements Result {
    public KnownResult { responseBytes = responseBytes.clone(); }
    @Override public byte[] responseBytes() { return responseBytes.clone(); }
  }
  public record KnownRejection(BackendFailure.Category category) implements Result {
    public KnownRejection { Objects.requireNonNull(category, "category"); }
  }
  public record SemanticRejection(KvFailure.Reason reason) implements Result {
    public SemanticRejection { Objects.requireNonNull(reason, "reason"); }
  }
  public record LeaseRejection(LeaseFailure.Reason reason) implements Result {
    public LeaseRejection { Objects.requireNonNull(reason, "reason"); }
  }
  public record ResultUnknown(BackendFailure.Category category) implements Result {
    public ResultUnknown {
      Objects.requireNonNull(category, "category");
    }
  }

  private final CommitControlStore control;
  private final OwnerForwarding.Directory directory;
  private final OwnerForwarding.AuthenticatedChannel channel;
  private final Consumer<String> diagnostic;
  private final boolean diagnosticEnabled;

  public MutationRelay(CommitControlStore control, OwnerForwarding.Directory directory,
      OwnerForwarding.AuthenticatedChannel channel) {
    this(control, directory, channel, NO_DIAGNOSTIC);
  }

  MutationRelay(CommitControlStore control, OwnerForwarding.Directory directory,
      OwnerForwarding.AuthenticatedChannel channel, Consumer<String> diagnostic) {
    this.control = Objects.requireNonNull(control, "control");
    this.directory = Objects.requireNonNull(directory, "directory");
    this.channel = Objects.requireNonNull(channel, "channel");
    this.diagnostic = Objects.requireNonNull(diagnostic, "diagnostic");
    this.diagnosticEnabled = diagnostic != NO_DIAGNOSTIC;
  }

  public CompletableFuture<Result> forward(MutationForwardRequest request, RequestScope scope) {
    Objects.requireNonNull(request, "request");
    Objects.requireNonNull(scope, "scope");
    if (request.hopCount() >= MutationForwardRequest.MAX_HOPS) {
      return CompletableFuture.failedFuture(new IllegalStateException("mutation forward hop limit exceeded"));
    }
    recordDiagnostic("relay-control-read");
    return control.read(scope).whenComplete((snapshot, failure) -> {
          if (failure != null) recordFailure("relay-control-read", failure);
        })
        .thenCompose(snapshot -> {
          recordDiagnostic("relay-owner-selection");
          return requireCurrentOwner(snapshot);
        })
        .thenCompose(owner -> resolveRouteAndSend(owner, request, scope, 0))
        .whenComplete((result, failure) -> {
          if (failure != null) recordFailure("relay-forward", failure);
        });
  }

  private CompletableFuture<CurrentOwner> requireCurrentOwner(
      Optional<ControlSnapshot> snapshot) {
    if (snapshot.isEmpty()) {
      recordDiagnostic("relay-control-snapshot-missing");
      return CompletableFuture.failedFuture(
          new IllegalStateException("authoritative M2 control state is missing"));
    }
    CommitState state = snapshot.orElseThrow().state();
    if (state.ownerInstance().isEmpty()) {
      recordDiagnostic("relay-control-owner-missing");
      return CompletableFuture.failedFuture(
          new BackendFailure(BackendFailure.Category.UNAVAILABLE));
    }
    recordDiagnostic("relay-control-owner-present");
    return CompletableFuture.completedFuture(
        new CurrentOwner(state.ownerInstance().orElseThrow(), state.ownerEpoch()));
  }

  private CompletableFuture<Result> resolveRouteAndSend(
      CurrentOwner owner, MutationForwardRequest request, RequestScope scope,
      int ownerRelocations) {
    recordDiagnostic("relay-route-resolution");
    return directory.resolve(request.tableGroupId(), owner.instance(), owner.epoch())
        .whenComplete((route, failure) -> {
          if (failure != null) recordFailure("relay-route-resolution", failure);
        })
        .thenCompose(route -> {
          recordDiagnostic("relay-owner-recheck");
          return control.read(scope).whenComplete((snapshot, failure) -> {
                if (failure != null) recordFailure("relay-owner-recheck", failure);
              })
            .thenCompose(this::requireCurrentOwner)
            .thenCompose(current -> {
              if (!current.equals(owner)) {
                if (ownerRelocations >= MAX_PRE_SEND_OWNER_RELOCATIONS) {
                  return CompletableFuture.failedFuture(
                      new BackendFailure(BackendFailure.Category.UNAVAILABLE));
                }
                return resolveRouteAndSend(current, request, scope, ownerRelocations + 1);
              }
              return sendToVerifiedRoute(owner, route, request, scope);
            });
        });
  }

  private CompletableFuture<Result> sendToVerifiedRoute(
      CurrentOwner owner,
      OwnerForwarding.Route route,
      MutationForwardRequest request,
      RequestScope scope) {
    if (!route.ownerInstance().equals(owner.instance()) || route.ownerEpoch() != owner.epoch()) {
      recordDiagnostic("relay-route-owner-mismatch");
      return CompletableFuture.failedFuture(new IllegalStateException(
          "owner directory result differs from authoritative control state"));
    }
    long remaining = Math.min(request.remainingTimeoutNanos(), scope.remainingDeadlineNanos());
    if (remaining <= 0) {
      return CompletableFuture.completedFuture(new KnownRejection(BackendFailure.Category.TIMEOUT));
    }
    MutationForwardRequest forwarded = request.forwardedOnce(owner.epoch(), remaining);
    recordDiagnostic("relay-send-once");
    return sendOnce(route, forwarded, scope);
  }

  private CompletableFuture<Result> sendOnce(
      OwnerForwarding.Route route, MutationForwardRequest request, RequestScope scope) {
    AtomicReference<CompletableFuture<OwnerForwarding.Reply>> sentReference = new AtomicReference<>();
    boolean started;
    try {
      started = scope.startIfOpen(() -> sentReference.set(channel.sendOnce(route, request, scope)));
    } catch (RuntimeException failure) {
      recordDiagnostic("relay-send-start-failed:" + classifyUnknown(failure));
      return CompletableFuture.completedFuture(new ResultUnknown(classifyUnknown(failure)));
    }
    if (!started) {
      BackendFailure.Category category = scope.isDeadlineExceeded()
          ? BackendFailure.Category.TIMEOUT : BackendFailure.Category.CANCELLED;
      recordDiagnostic("relay-send-not-started:" + category);
      return CompletableFuture.completedFuture(new KnownRejection(category));
    }
    CompletableFuture<OwnerForwarding.Reply> sent = sentReference.get();
    if (sent == null) {
      recordDiagnostic("relay-send-missing-future");
      return CompletableFuture.completedFuture(new ResultUnknown(BackendFailure.Category.UNKNOWN));
    }
    return sent.<Result>handle((reply, failure) -> {
      if (failure != null) recordFailure("relay-send-completion", failure);
      else if (diagnosticEnabled && reply instanceof OwnerForwarding.Unknown unknown) {
        recordDiagnostic("relay-channel-reply-unknown:" + unknown.category());
      }
      Result result = mapReply(reply, failure);
      if (diagnosticEnabled) recordDiagnostic("relay-result:" + describe(result));
      return result;
    });
  }

  private static String describe(Result result) {
    if (result instanceof ResultUnknown unknown) return "unknown/" + unknown.category();
    if (result instanceof KnownRejection rejected) return "rejected/" + rejected.category();
    if (result instanceof KnownResult) return "completed";
    if (result instanceof LeaseRejection rejected) return "lease-rejected/" + rejected.reason();
    return "semantic-rejected";
  }

  private void recordDiagnostic(String stage) {
    if (!diagnosticEnabled) return;
    try {
      diagnostic.accept(stage);
    } catch (RuntimeException ignored) {
      // Diagnostics must not alter the forwarded mutation result.
    }
  }

  private void recordFailure(String stage, Throwable failure) {
    Throwable cause = CompletionFailures.unwrapCompletion(failure);
    recordDiagnostic(stage + "-failure:" + classifyUnknown(cause) + ":"
        + cause.getClass().getSimpleName());
  }

  private static Result mapReply(OwnerForwarding.Reply reply, Throwable failure) {
    if (failure != null || reply == null) {
      return new ResultUnknown(failure == null
          ? BackendFailure.Category.UNKNOWN : classifyUnknown(failure));
    }
    if (reply instanceof OwnerForwarding.Completed completed) {
      return new KnownResult(completed.operationResult());
    }
    if (reply instanceof OwnerForwarding.Rejected rejected) {
      return new KnownRejection(rejected.category());
    }
    if (reply instanceof OwnerForwarding.SemanticRejected rejected) {
      return new SemanticRejection(rejected.reason());
    }
    if (reply instanceof OwnerForwarding.LeaseRejected rejected) {
      return new LeaseRejection(rejected.reason());
    }
    return new ResultUnknown(((OwnerForwarding.Unknown) reply).category());
  }

  private static BackendFailure.Category classifyUnknown(Throwable failure) {
    Throwable cause = CompletionFailures.unwrapCompletion(failure);
    if (cause instanceof BackendFailure backend) {
      return backend.category();
    }
    return BackendFailure.Category.UNKNOWN;
  }

  private record CurrentOwner(String instance, long epoch) {}
}
