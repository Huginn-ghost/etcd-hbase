package io.etcdhbase.core.commit;

/** A selected publication temporarily prevents a system-record retirement. */
public class GcPublicationInFlightException extends IllegalStateException {
  private static final long serialVersionUID = 1L;

  public GcPublicationInFlightException() {
    super("GC waits for the selected publication to finalize");
  }
}
