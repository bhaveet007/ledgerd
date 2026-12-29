# 2. The journal is the outbox

**Context.** Saving a transfer and publishing an event are two writes. A crash between them loses an event or announces a transfer that never happened.

**Decision.** Events are read from committed transfers. The relay stores only a cursor.

**Consequences.** An event exists if and only if its transfer does. A crash after publishing but before saving the cursor delivers the event again, so consumers must deduplicate on `seq`. One failing event blocks those behind it. That is deliberate, because skipping it would break ordering.
