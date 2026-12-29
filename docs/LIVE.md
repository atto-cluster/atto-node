# Native counter demonstration

Run `cargo test --test live -- --nocapture` to provision ephemeral test identities and start one owner and two relays. The test kills a relay, overlaps two grants and restarts the replacement from its local database.

    atto-node owner BIND DIR EPOCH INCARNATION DB
    atto-node relay BIND DIR TARGET SERVER_NAME OUT_DIR

BIND is a socket address. TARGET can also use DNS. DIR contains ca.der, server.der, key.der (PKCS#8) and allowed.der (pinned client leaf). OUT_DIR supplies ca.der, client.der and client-key.der. Keep private keys outside the image. Use separate trust domains for ingress and upstream in deployment. All clients sharing the authorized identity must coordinate delivery IDs.

The v1 demo serves actor 3, sender 2, schema 1. Send one unsigned big-endian 64-bit increment per frame. Correlation identifies a stable delivery across retries and epochs. Processed means the matching transaction committed. A conflicting reuse closes the session. A disconnect leaves delivery uncertain. Retry only with the identical ID and value.

Only a trusted operator may issue an increasing nonzero epoch and fresh incarnation. The SQLite file must stay on the same local filesystem. No distributed election, cross-host replication, or automatic promotion. Event retention is unbounded on disk. Each node caps sessions at 64 and the actor caps outstanding increments at 16. SIGINT or SIGTERM stops accepts and waits for sessions and mailbox completion. Socket timeouts are per operation.
