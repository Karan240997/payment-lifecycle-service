package portfolio.payments;

import static org.junit.jupiter.api.Assertions.*;

import java.util.HashSet;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(properties="spring.datasource.url=jdbc:h2:mem:payment-test;MODE=PostgreSQL;DB_CLOSE_DELAY=-1")
class LifecycleTest {
    @Autowired Lifecycle api;
    @Autowired JdbcTemplate db;
    static final String M="demo-merchant";
    Lifecycle.Result post(String p,String op,String key,long n) { return post(p,op,key,n,"none"); }
    Lifecycle.Result post(String p,String op,String key,long n,String fault) {
        return api.submit(M,p,op,key,new Lifecycle.Intent(n,"USD"),fault);
    }
    long ledger(String id) {
        return db.queryForObject("SELECT COUNT(*) FROM ledger WHERE operation_id=?",Long.class,id);
    }
    long effects(String id) {
        return db.queryForObject("SELECT COUNT(*) FROM processor_effects WHERE id=?",Long.class,id);
    }
    @Test void sameIntentConcurrentHundred() throws Exception {
        String p="concurrent";
        post(p,"authorize","cc-a",10_000);
        try(var exec=Executors.newFixedThreadPool(16)) {
            List<Callable<Lifecycle.Result>> calls=IntStream.range(0,100)
                    .<Callable<Lifecycle.Result>>mapToObj(i->()->post(p,"capture","cc-c",8_000)).toList();
            var result=new HashSet<Lifecycle.Result>();
            for (var f:exec.invokeAll(calls)) result.add(f.get());
            assertEquals(1,result.size());
            var r=result.iterator().next();
            assertEquals("SUCCEEDED",r.state());
            assertEquals(2,ledger(r.operationId()));
            assertEquals(1,effects(r.operationId()));
            assertEquals(8000,api.state(M,p).captured());
            assertEquals(0,api.state(M,p).captureHeld());
        }
    }
    @Test void competingPartialCaptureAndRefundCannotOverspend() throws Exception {
        String p="competing";
        post(p,"authorize","race-a",1_000);
        try(var exec=Executors.newFixedThreadPool(2)) {
            for(String kind:List.of("capture","refund")) {
                List<Callable<Boolean>> calls=IntStream.range(0,2).<Callable<Boolean>>mapToObj(i->()->{
                    try {
                        post(p,kind,kind+"-"+i,kind.equals("capture") ? 700 : 600);
                        return true;
                    } catch (Lifecycle.Rejected ex) { assertEquals(409,ex.status); return false; }
                }).toList();
                int ok=0;
                for (var f:exec.invokeAll(calls)) if (f.get()) ok++;
                assertEquals(1,ok);
            }
        }
        assertEquals(700,api.state(M,p).captured());
        assertEquals(600,api.state(M,p).refunded());
    }
    @Test void uncertainProcessorEffectRemainsHeldAndReconcilesOnce() {
        String p="pending";
        post(p,"authorize","pen-a",1_500);
        var pending=post(p,"capture","pen-c",1_300,"processor-reply-lost");
        assertEquals("PENDING",pending.state());
        assertEquals(1,effects(pending.operationId()));
        assertEquals(0,ledger(pending.operationId()));
        assertEquals(1300,api.state(M,p).captureHeld());
        assertEquals(409,assertThrows(Lifecycle.Rejected.class,
            ()->post(p,"capture","pen-competing",300)).status);
        var recovered=api.recover(M,pending.operationId());
        assertEquals("SUCCEEDED",recovered.state());
        assertEquals(pending.operationId(),recovered.operationId());
        assertEquals(recovered,post(p,"capture","pen-c",1_300));
        assertEquals(recovered,api.poll(M,recovered.operationId()));
        assertEquals(1,effects(recovered.operationId()));
        assertEquals(2,ledger(recovered.operationId()));
        assertEquals(1300,api.state(M,p).captured());
        assertEquals(0,api.state(M,p).captureHeld());
    }
    @Test void preDispatchLossRequiresRecoveryWithoutChangingIntent() {
        String p="not-dispatched";
        post(p,"authorize","predispatch-a",1_000);
        var pending=post(p,"capture","predispatch-c",900,"before-processor");
        assertEquals("PENDING",pending.state());
        assertEquals(900,api.state(M,p).captureHeld());
        assertEquals(0,effects(pending.operationId()));
        assertEquals(pending,api.poll(M,pending.operationId()));
        assertEquals(0,effects(pending.operationId()));
        assertEquals(409,assertThrows(Lifecycle.Rejected.class,
                ()->post(p,"capture","predispatch-another",900)).status);
        var recovered=api.recover(M,pending.operationId());
        assertEquals("SUCCEEDED",recovered.state());
        assertEquals(pending.operationId(),recovered.operationId());
        assertEquals(recovered,api.recover(M,pending.operationId()));
        assertEquals(1,effects(pending.operationId()));
        assertEquals(2,ledger(pending.operationId()));
        assertEquals(900,api.state(M,p).captured());
        assertEquals(0,api.state(M,p).captureHeld());
    }
    @Test void idempotencyKeyBindsPayloadIncludingPayment() {
        post("bind1","authorize","bind-a1",1_200);
        post("bind2","authorize","bind-a2",1_200);
        post("bind1","capture","bind-c",600);
        assertEquals(409,assertThrows(Lifecycle.Rejected.class,()->post("bind1","capture","bind-c",500)).status);
        assertEquals(409,assertThrows(Lifecycle.Rejected.class,()->post("bind2","capture","bind-c",600)).status);
        assertEquals(409,assertThrows(Lifecycle.Rejected.class,()->api.submit(M,"bind1","capture","bind-e",
                new Lifecycle.Intent(5L,"EUR"),"none")).status);
        assertEquals(0,api.state(M,"bind2").captured());
    }
    @Test void balancedButWrongPostingAndPrematurePostingFailTheAudit() {
        String payment="audit-projection";
        post(payment,"authorize","audit-a",1_500);
        var captured=post(payment,"capture","audit-c",600);
        var refund=post(payment,"refund","audit-r",100,"before-finalize");
        assertEquals(0,api.audit().unbalanced());
        try {
            db.update("UPDATE ledger SET signed_minor=signed_minor / 2 WHERE operation_id=?",
                    captured.operationId());
            assertEquals(1,api.audit().unbalanced());
            db.update("UPDATE ledger SET signed_minor=signed_minor * 2 WHERE operation_id=?",
                    captured.operationId());
            db.update("UPDATE ledger SET account='UNRECOGNIZED' WHERE operation_id=? AND line=1",
                    captured.operationId());
            assertEquals(1,api.audit().unbalanced());
            db.update("INSERT INTO ledger VALUES (?,?,?,?,?)",
                    refund.operationId(),1,"USD","PROCESSOR_CLEARING",-100);
            db.update("INSERT INTO ledger VALUES (?,?,?,?,?)",
                    refund.operationId(),2,"USD","MERCHANT_PAYABLE",100);
            assertEquals(2,api.audit().unbalanced());
        } finally {
            db.update("UPDATE ledger SET account='PROCESSOR_CLEARING', signed_minor=600 WHERE operation_id=? AND line=1",
                    captured.operationId());
            db.update("UPDATE ledger SET signed_minor=-600 WHERE operation_id=? AND line=2",
                    captured.operationId());
            db.update("DELETE FROM ledger WHERE operation_id=?",refund.operationId());
        }
        assertEquals("SUCCEEDED",api.recover(M,refund.operationId()).state());
        assertEquals(0,api.audit().unbalanced());
    }
    @Test void lostRelayAckReplaysWithoutSecondInboxEffect() {
        api.relay(M,false);
        post("relay","authorize","relay-a",1_000);
        var captured=post("relay","capture","relay-c",1_000);
        var before=api.audit();
        var review=api.relay(M,true);
        assertEquals(1,review.get("newEffects"));
        assertEquals(0,review.get("acknowledged"));
        assertEquals(before.pendingOutbox(),api.audit().pendingOutbox());
        var recovery=api.relay(M,false);
        assertEquals(1,recovery.get("newEffects"));
        assertEquals(2,recovery.get("acknowledged"));
        assertEquals(0,api.audit().pendingOutbox());
        assertEquals(2,api.audit().inboxEffects()-before.inboxEffects());
        assertEquals(1,db.queryForObject("SELECT COUNT(*) FROM inbox WHERE event_id=?",Long.class,captured.operationId()));
        assertEquals(0,api.audit().unbalanced());
    }
}
