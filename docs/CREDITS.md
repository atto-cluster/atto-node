# Opt-in counter credits

Use owner-v2 in place of owner for the direct counter endpoint. The v1 owner and relay are unchanged. Negotiate offer 2..2 with schema 1 on the authenticated stream. Send a v2 request with empty payload, stable delivery identity, and an absolute Unix millisecond deadline. Each stream may have one reservation. Status 0 reserves one eight-byte increment and one slot. The receiver waits on a condition variable for at most three seconds, capped by the supplied deadline. Status 1 means no effect (capacity timeout or expired request). Status 2 means stale route.

After 0 send the same header and deadline with the eight-byte big-endian value, or a cancellation with no payload. Status 3 confirms reservation cancellation. Status 4 confirms a durable effect or matching duplicate. A changed identity closes the connection. Never interpret a lost response as proof that a write failed.

The request deadline gates admission and the start of processing. It cannot undo a transaction in progress. Disconnects release uncommitted reservations when detected. Socket idle timeouts are per operation. The endpoint is a demonstration of synchronous credit waiting on bounded connection threads. It does not multiplex or cancel already executing work.

## Inline counter increment

For the fixed-size counter, the initial request may carry exactly eight bytes. This waits for credit and returns the final status directly. There is no grant byte and no cancellation window in this mode. At most one such request per connection waits outside the mailbox, with at most 64 sessions. This bound concerns accepted counter data. The generic wire decoder can transiently allocate up to its frame size limit before rejecting another length.
