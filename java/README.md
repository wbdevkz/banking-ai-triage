# Triage · Java 17–21

Run the policy reviewer in Java alongside the original Kafka service.

Run `sh run.sh` here on JDK 17 or 21 for deterministic checks and sample output. [Demo.java](Demo.java) contains the domain code and assertions.

For optional inference set `LOCAL_MODEL_BIN` to an absolute path to a trusted local executable. It reads a UTF-8 prompt on stdin and returns one line on stdout. The [adapter](Model.java) limits each invocation to 30 seconds. Missing or invalid responses trigger a deterministic fallback. Only sample inputs are used. CI runs offline without weights.

Independent portfolio exercise built with Codex. The local model can suggest a choice within the evidence. A human retains responsibility for any action.

This standalone reviewer uses synthetic versioned snapshots and a fixed policy subset. The supplier simulates two reads around inference. It does not subscribe to the broker or persist drafts. The parent Spring Boot service implements the Kafka inbox.
