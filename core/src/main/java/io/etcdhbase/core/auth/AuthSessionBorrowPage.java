package io.etcdhbase.core.auth;

import io.etcdhbase.core.bytes.ByteKey;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** One bounded page of borrow rows for exactly one token digest. */
public record AuthSessionBorrowPage(
    List<AuthSessionBorrow> borrows,
    Optional<ByteKey> lastBorrowId,
    boolean exhausted,
    long encodedBytes,
    long physicalRows,
    long scanRpcCalls) {
  public AuthSessionBorrowPage {
    borrows = List.copyOf(borrows);
    Objects.requireNonNull(lastBorrowId, "lastBorrowId");
    if (encodedBytes < 0 || physicalRows < borrows.size() || scanRpcCalls < 1
        || lastBorrowId.isPresent() && physicalRows == 0
        || !exhausted && lastBorrowId.isEmpty()
        || !borrows.isEmpty() && lastBorrowId.isEmpty()) {
      throw new IllegalArgumentException("invalid authentication session borrow page");
    }
    var borrowIds = new HashSet<ByteKey>();
    for (AuthSessionBorrow borrow : borrows) {
      if (!borrowIds.add(borrow.borrowId())) {
        throw new IllegalArgumentException("borrow scan page contains duplicate borrow IDs");
      }
    }
  }
}
