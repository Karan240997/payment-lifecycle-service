package portfolio.payments;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.SQLException;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class Lifecycle {
    public record Intent(Long amountMinor, String currency) {}
    public record Result(String operationId, String paymentId, String operation, String state,
                         long amountMinor, String currency) {}
    public record State(String paymentId, String currency, long authorized, long captured, long refunded,
                        long captureHeld, long refundHeld) {}
    public record Audit(long processorEffects, long finalized, long ledgerLines, long unbalanced,
                        long pendingOutbox, long inboxEffects) {}
    record Op(String id, String merchant, String payment, String kind, String fingerprint, String currency,
              long amount, String state) {}
    public static class Rejected extends RuntimeException {
        public final int status;
        Rejected(int status, String message) { super(message); this.status=status; }
    }

    private static final String FIELDS = "id, merchant, payment, kind, fingerprint, currency, minor, operation_state";
    private final JdbcTemplate db;
    private final TransactionTemplate tx;
    enum LockMode { MERCHANT, PAYMENT }
    enum RelayMode { OVERLAP, LEASED }
    private final RelayMode relayMode;
    private final int relayLeaseMs;
    private final int relayClaimSize;
    private final LockMode mode;
    private final int processorReplyDelayMs;

    Lifecycle(JdbcTemplate db, PlatformTransactionManager tx,
              @Value("${payments.lock-mode:MERCHANT}") LockMode mode,
              @Value("${payments.demo-processor-reply-delay-ms:0}") int processorReplyDelayMs,
              @Value("${payments.relay-mode:OVERLAP}") RelayMode relayMode,
              @Value("${payments.relay-lease-ms:30000}") int relayLeaseMs,
              @Value("${payments.relay-claim-size:100}") int relayClaimSize) {
        if (relayClaimSize < 1 || relayClaimSize > 100)
            throw new IllegalArgumentException("relay claim size must be between 1 and 100");
        this.relayClaimSize = relayClaimSize;
        if (relayLeaseMs < 1) throw new IllegalArgumentException("relay lease must be positive");
        this.relayMode = relayMode;
        this.relayLeaseMs = relayLeaseMs;
        if (processorReplyDelayMs < 0 || processorReplyDelayMs > 1000)
            throw new IllegalArgumentException("processor reply delay must be between 0 and 1000 ms");
        this.processorReplyDelayMs = processorReplyDelayMs;
        this.mode=mode;
        this.db=db;
        this.tx=new TransactionTemplate(tx);
    }
    void lock(String merchant) {
        // KEY SHARE permits other candidate writers and conflicts with the old exclusive merchant lock.
        String clause=mode==LockMode.PAYMENT ? " FOR KEY SHARE" : " FOR UPDATE";
        if (db.queryForList("SELECT id FROM merchants WHERE id=?"+clause,String.class,merchant).isEmpty())
            throw new Rejected(404, "unknown merchant");
    }
    private void lockIntent(String merchant,String kind,String key) {
        db.update("""
            INSERT INTO payment_intent_locks(merchant,kind,idem_key) VALUES (?,?,?)
            ON CONFLICT (merchant,kind,idem_key) DO NOTHING
            """,merchant,kind,key);
        db.queryForObject("""
            SELECT idem_key FROM payment_intent_locks WHERE merchant=? AND kind=? AND idem_key=? FOR UPDATE
            """,String.class,merchant,kind,key);
    }
    // Each retry starts a new DB transaction. The processor call is outside this callback.
    private <T> T reserveWithRetry(TransactionCallback<T> work) {
        for (int attempt=1; ; attempt++) {
            try {
                return tx.execute(work);
            } catch (DataAccessException error) {
                if (mode!=LockMode.PAYMENT || attempt>=3 || !isDeadlock(error)) throw error;
            }
        }
    }
    private static boolean isDeadlock(Throwable error) {
        for (Throwable cause=error; cause!=null; cause=cause.getCause())
            if (cause instanceof SQLException sql && "40P01".equals(sql.getSQLState())) return true;
        return false;
    }
    static void token(String value,int length) {
        if (value==null || value.length()>length || !value.matches("[A-Za-z0-9_.-]+"))
            throw new Rejected(400,"invalid synthetic token");
    }
    static String digest(String value) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }
    List<Op> ops(String where,Object... args) {
        return db.query("SELECT "+FIELDS+" FROM operations WHERE "+where,(r,i)->new Op(
                r.getString(1),r.getString(2),r.getString(3),r.getString(4),r.getString(5),r.getString(6).trim(),
                r.getLong(7),r.getString(8)),args);
    }
    State state(String merchant,String payment) {
        return db.query("""
                SELECT currency,authorized,captured,refunded,capture_held,refund_held
                FROM payments WHERE merchant=? AND id=?
                """,(r,i)->new State(payment,r.getString(1).trim(),r.getLong(2),r.getLong(3),
                r.getLong(4),r.getLong(5),r.getLong(6)),merchant,payment).stream().findFirst()
            .orElseThrow(()->new Rejected(404,"unknown payment"));
    }
    public Result submit(String merchant,String payment,String kind,String key,Intent intent,String fault) {
        token(merchant,48); token(payment,48); token(key,96);
        if (!List.of("authorize","capture","refund").contains(kind))
            throw new Rejected(404,"unknown operation");
        if (!List.of("none","before-processor","processor-reply-lost","before-finalize").contains(fault))
            throw new Rejected(400,"unknown write fault");
        if (intent==null || intent.amountMinor()==null || intent.amountMinor()<=0 ||
                intent.amountMinor()>1_000_000_000_000L || intent.currency()==null ||
                !List.of("USD","EUR").contains(intent.currency()))
            throw new Rejected(400,"positive minor units (max 10^12) and USD or EUR required");
        String fp=digest(String.join("\n",merchant,payment,kind,intent.currency(),Long.toString(intent.amountMinor())));
        Op op=reserveWithRetry(st->{
            lock(merchant);
            if (mode==LockMode.PAYMENT) lockIntent(merchant,kind,key);
            List<Op> prior=ops("merchant=? AND kind=? AND idem_key=?",merchant,kind,key);
            if (!prior.isEmpty()) {
                if (!prior.getFirst().fingerprint().equals(fp))
                    throw new Rejected(409,"idempotency key reused with different intent");
                return prior.getFirst();
            }
            long amount=intent.amountMinor();
            if (kind.equals("authorize")) {
                if (mode==LockMode.PAYMENT) {
                    int inserted=db.update("""
                            INSERT INTO payments(merchant,id,currency) VALUES (?,?,?) ON CONFLICT (merchant,id) DO NOTHING
                            """,merchant,payment,intent.currency());
                    if (inserted==0) throw new Rejected(409,"payment already exists");
                } else {
                    if (db.queryForObject("SELECT COUNT(*) FROM payments WHERE merchant=? AND id=?",Long.class,
                            merchant,payment)>0) throw new Rejected(409,"payment already exists");
                    db.update("INSERT INTO payments(merchant,id,currency) VALUES (?,?,?)",merchant,payment,intent.currency());
                }
            } else {
                if (mode==LockMode.PAYMENT)
                    db.queryForList("SELECT id FROM payments WHERE merchant=? AND id=? FOR UPDATE",String.class,merchant,payment);
                State cur=state(merchant,payment);
                if (!cur.currency().equals(intent.currency())) throw new Rejected(409,"currency mismatch");
                if (kind.equals("capture")) {
                    if (amount>cur.authorized()-cur.captured()-cur.captureHeld()) throw new Rejected(409,"capture budget exceeded");
                    db.update("UPDATE payments SET capture_held=capture_held+? WHERE merchant=? AND id=?",
                            amount,merchant,payment);
                } else {
                    if (amount>cur.captured()-cur.refunded()-cur.refundHeld()) throw new Rejected(409,"refund budget exceeded");
                    db.update("UPDATE payments SET refund_held=refund_held+? WHERE merchant=? AND id=?",
                            amount,merchant,payment);
                }
            }
            String id=UUID.randomUUID().toString();
            db.update("""
                    INSERT INTO operations(id,merchant,payment,kind,idem_key,fingerprint,currency,minor,operation_state)
                    VALUES (?,?,?,?,?,?,?,?,'PENDING')
                    """,id,merchant,payment,kind,key,fp,intent.currency(),amount);
            return new Op(id,merchant,payment,kind,fp,intent.currency(),amount,"PENDING");
        });
        return op.state().equals("SUCCEEDED") ? result(op) : finish(op,fault);
    }

    private Result finish(Op op,String fault) {
        // The reservation committed; this cut models a JVM dying before the outbound call.
        if (fault.equals("before-processor")) return result(op);
        // No application transaction spans the processor call. Simulator is a separate commit boundary.
        tx.executeWithoutResult(st -> {
            lock(op.merchant());
            if (mode==LockMode.PAYMENT) {
                int inserted=db.update("""
                        INSERT INTO processor_effects(id,fingerprint,minor) VALUES (?,?,?) ON CONFLICT (id) DO NOTHING
                        """,op.id(),op.fingerprint(),op.amount());
                if (inserted==1) return;
            }
            record Receipt(String fingerprint,long amount) {}
            List<Receipt> prior=db.query("SELECT fingerprint,minor FROM processor_effects WHERE id=?",
                    (row,index)->new Receipt(row.getString("fingerprint"),row.getLong("minor")),op.id());
            if (prior.isEmpty()) {
                db.update("INSERT INTO processor_effects(id,fingerprint,minor) VALUES (?,?,?)",op.id(),op.fingerprint(),op.amount());
            } else if (!prior.getFirst().equals(new Receipt(op.fingerprint(),op.amount()))) {
                throw new Rejected(502,"processor receipt differs from reserved intent; reconcile before retrying");
            }
        });
        // The simulated remote effect has committed. No DB connection or lock is held
        // while the caller waits for the synthetic processor response.
        if (processorReplyDelayMs > 0) {
            try {
                Thread.sleep(processorReplyDelayMs);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new Rejected(503, "processor outcome pending; retry with the original key");
            }
        }
        if (!fault.equals("none")) return result(op);

        return tx.execute(st -> {
            lock(op.merchant());
            String filter=mode==LockMode.PAYMENT ? "id=? AND merchant=? FOR UPDATE" : "id=? AND merchant=?";
            Op current=ops(filter,op.id(),op.merchant()).getFirst();
            if (current.state().equals("SUCCEEDED")) return result(current);
            long n=op.amount();
            switch (op.kind()) {
                case "authorize" -> db.update("UPDATE payments SET authorized=? WHERE merchant=? AND id=?",
                        n,op.merchant(),op.payment());
                case "capture" -> db.update("""
                        UPDATE payments SET captured=captured+?,capture_held=capture_held-? WHERE merchant=? AND id=?
                        """,n,n,op.merchant(),op.payment());
                case "refund" -> db.update("""
                        UPDATE payments SET refunded=refunded+?,refund_held=refund_held-? WHERE merchant=? AND id=?
                        """,n,n,op.merchant(),op.payment());
                default -> throw new IllegalStateException("unknown operation");
            }
            if (!op.kind().equals("authorize")) {
                long signed=op.kind().equals("capture") ? n : -n;
                db.update("INSERT INTO ledger VALUES (?,?,?,?,?)",op.id(),1,op.currency(),"PROCESSOR_CLEARING",signed);
                db.update("INSERT INTO ledger VALUES (?,?,?,?,?)",op.id(),2,op.currency(),"MERCHANT_PAYABLE",-signed);
            }
            db.update("INSERT INTO outbox(event_id) VALUES (?)",op.id());
            db.update("UPDATE operations SET operation_state='SUCCEEDED' WHERE id=?",op.id());
            return result(new Op(op.id(),op.merchant(),op.payment(),op.kind(),op.fingerprint(),
                    op.currency(),n,"SUCCEEDED"));
        });
    }
    public Result poll(String merchant,String id) {
        token(merchant,48); token(id,40);
        return ops("merchant=? AND id=?",merchant,id).stream().map(Lifecycle::result).findFirst()
                .orElseThrow(()->new Rejected(404,"unknown operation"));
    }
    public Result recover(String merchant,String id) {
        token(merchant,48); token(id,40);
        Op op=ops("merchant=? AND id=?",merchant,id).stream().findFirst()
                .orElseThrow(()->new Rejected(404,"unknown operation"));
        return op.state().equals("SUCCEEDED") ? result(op) : finish(op,"none");
    }
    static Result result(Op op) { return new Result(op.id(),op.payment(),op.kind(),op.state(),op.amount(),op.currency()); }
    private List<String> relayBatch(String merchant, String claim) {
        if (claim == null) {
            return db.queryForList("""
                    SELECT o.event_id FROM outbox o JOIN operations p ON p.id=o.event_id
                    WHERE p.merchant=? AND NOT o.acknowledged
                      AND (o.lease_until IS NULL OR o.lease_until <= CURRENT_TIMESTAMP)
                    ORDER BY o.event_id LIMIT 100
                    """, String.class, merchant);
        }
        // One short transaction. The receiver runs only after this transaction commits.
        return tx.execute(st -> db.queryForList("""
                WITH ready AS (
                    SELECT o.event_id FROM outbox o JOIN operations p ON p.id=o.event_id
                    WHERE p.merchant=? AND NOT o.acknowledged
                      AND (o.lease_until IS NULL OR o.lease_until <= statement_timestamp())
                    ORDER BY o.event_id LIMIT ? FOR UPDATE OF o SKIP LOCKED
                ), claimed AS (
                    UPDATE outbox o SET lease_token=?,
                        lease_until=statement_timestamp() + (? * interval '1 millisecond')
                    FROM ready WHERE o.event_id=ready.event_id RETURNING o.event_id
                ) SELECT event_id FROM claimed ORDER BY event_id
                """, String.class, merchant, relayClaimSize, claim, relayLeaseMs));
    }

    private int acknowledge(String id, String claim) {
        if (claim == null) {
            return db.update("""
                    UPDATE outbox SET acknowledged=TRUE, lease_token=NULL, lease_until=NULL
                    WHERE event_id=? AND NOT acknowledged
                      AND (lease_until IS NULL OR lease_until <= CURRENT_TIMESTAMP)
                    """, id);
        }
        // Check the database clock *after* the row lock is acquired, including after a lock wait.
        return db.update("""
                WITH owned AS MATERIALIZED (
                    SELECT event_id, lease_until FROM outbox WHERE event_id=? AND lease_token=?
                      AND NOT acknowledged FOR UPDATE
                ) UPDATE outbox o SET acknowledged=TRUE, lease_token=NULL, lease_until=NULL
                FROM owned WHERE o.event_id=owned.event_id AND owned.lease_until > clock_timestamp()
                """, id, claim);
    }

    public Map<String,Object> relay(String merchant,boolean loseAck) {
        token(merchant,48);
        String claim = relayMode == RelayMode.LEASED ? UUID.randomUUID().toString() : null;
        List<String> pending = relayBatch(merchant, claim);
        int accepted=0,acked=0;
        for (String id:pending) {
            // Independently committed sink. At-least-once delivery; event_id is the deduplication key.
            accepted+=tx.execute(st->{
                lock(merchant);
                if (mode==LockMode.PAYMENT) return db.update(
                        "INSERT INTO inbox(event_id) VALUES (?) ON CONFLICT (event_id) DO NOTHING",id);
                if (db.queryForObject("SELECT COUNT(*) FROM inbox WHERE event_id=?",Long.class,id)>0) return 0;
                return db.update("INSERT INTO inbox(event_id) VALUES (?)",id);
            });
            if (loseAck) break;
            int updated = acknowledge(id, claim);
            acked += updated;
            if (claim != null && updated == 0) break;
        }
        return Map.of("newEffects",accepted,"acknowledged",acked,"ackDropped",loseAck&&!pending.isEmpty());
    }
    long count(String q) { return db.queryForObject(q,Long.class); }
    public Audit audit() {
        return tx.execute(st->new Audit(count("SELECT COUNT(*) FROM processor_effects"),
                count("SELECT COUNT(*) FROM operations WHERE operation_state='SUCCEEDED'"),
                count("SELECT COUNT(*) FROM ledger"),
                count("""
                SELECT COUNT(*) FROM (
                  SELECT o.id FROM operations o LEFT JOIN ledger l ON o.id=l.operation_id
                  GROUP BY o.id,o.currency,o.kind,o.minor,o.operation_state
                  HAVING (
                    o.operation_state='SUCCEEDED' AND o.kind IN ('capture','refund')
                    AND (
                      COUNT(l.line)<>2 OR
                      COUNT(CASE WHEN l.line=1 AND l.currency=o.currency
                        AND l.account='PROCESSOR_CLEARING'
                        AND l.signed_minor=CASE WHEN o.kind='capture' THEN o.minor ELSE -o.minor END
                        THEN 1 END)<>1 OR
                      COUNT(CASE WHEN l.line=2 AND l.currency=o.currency
                        AND l.account='MERCHANT_PAYABLE'
                        AND l.signed_minor=CASE WHEN o.kind='capture' THEN -o.minor ELSE o.minor END
                        THEN 1 END)<>1
                    )
                  ) OR (
                    (o.operation_state<>'SUCCEEDED' OR o.kind='authorize') AND COUNT(l.line)<>0
                  )
                ) bad
                """),
                count("SELECT COUNT(*) FROM outbox WHERE NOT acknowledged"),count("SELECT COUNT(*) FROM inbox")));
    }
}
