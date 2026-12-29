# 3. Telling a torn write from corruption

**Context.** A crash can leave a partial last record. Damage can also appear in the middle of the log.

**Decision.** A bad record that reaches the end of the file is dropped, since it was never acknowledged. A bad record with data after it stops startup.

**Consequences.** Normal crashes recover without help, and damage to acknowledged data is reported instead of silently truncated. One case is ambiguous: a damaged length that points past the end of the file looks like a torn write. Detecting that would need a checksum over the header as well.
