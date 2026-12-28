import java.util.*;
import java.util.function.*;

public class Demo {
    record Policy(String citation, String scope, String signal, String evidence) {}
    record Snapshot(UUID id, String signal, long revision) {}
    record Result(String status, String citation, String text) {}
    static final Result HOLD = new Result("human_review","","");
    static final List<Policy> policies = List.of(
        new Policy("P01@2","payments","DUPLICATE_CAPTURE","Compare settlement references."),
        new Policy("P02@3","payments","TIMEOUT","Check provider status before considering a retry."),
        new Policy("P03@1","payments","DISPUTE","Collect the original authorization reference."),
        new Policy("P04@1","internal","TIMEOUT","Restricted example."));

    static Result investigate(Supplier<Snapshot> read, List<Policy> docs, Function<String,String> infer) {
        Snapshot before = read.get();
        var hits = docs.stream().filter(p -> p.scope.equals("payments")
                && p.signal.equals(before.signal)).toList();
        if (hits.size()!=1) return HOLD;
        Policy rule = hits.get(0);
        String response = infer.apply("Summarize for review. Return citation|summary. "
                + rule.citation + "|" + rule.evidence);
        if (!before.equals(read.get())) return HOLD;
        if (response.isBlank()) return new Result("evidence_only",rule.citation,rule.evidence);
        String[] parts = response.split("[|]",-1);
        if (parts.length!=2 || !parts[0].equals(rule.citation) || parts[1].isBlank()
                || parts[1].length()>300 || parts[1].lines().count()!=1) return HOLD;
        return new Result("unverified_draft",rule.citation,parts[1].strip());
    }

    public static void main(String[] args) {
        var id = UUID.randomUUID();
        var current = new Snapshot(id,"TIMEOUT",1);
        assert investigate(() -> current,policies,p -> "P04@1|wrong").equals(HOLD);
        assert investigate(() -> current,policies,p -> "P02@3|Verify status").status.equals("unverified_draft");
        var version = new java.util.concurrent.atomic.AtomicLong();
        assert investigate(() -> new Snapshot(id,"TIMEOUT",version.incrementAndGet()),
                policies,p -> "P02@3|Verify status").equals(HOLD);
        var ambiguous = new ArrayList<>(policies);
        ambiguous.add(policies.get(1));
        assert investigate(() -> current,ambiguous,p -> { throw new AssertionError(); }).equals(HOLD);
        for (var signal : List.of("TIMEOUT","DISPUTE","DUPLICATE_CAPTURE","UNKNOWN"))
            System.out.println(investigate(() -> new Snapshot(id,signal,1),policies,Model::ask));
    }
}
