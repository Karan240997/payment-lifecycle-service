package portfolio.payments;

import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/v1/merchants/{merchant}")
class Api {
    private final Lifecycle engine;
    Api(Lifecycle engine) { this.engine=engine; }

    @PostMapping("/payments/{payment}/{kind}")
    ResponseEntity<Lifecycle.Result> submit(@PathVariable String merchant, @PathVariable String payment,
            @PathVariable String kind,@RequestHeader("Idempotency-Key") String key,
            @RequestHeader(value="X-Demo-Fault",defaultValue="none") String fault,
            @RequestBody Lifecycle.Intent request) {
        var r=engine.submit(merchant,payment,kind,key,request,fault);
        if (r.state().equals("PENDING")) return ResponseEntity.accepted()
                .header("Location","/v1/merchants/"+merchant+"/operations/"+r.operationId()).body(r);
        return ResponseEntity.ok(r);
    }
    @GetMapping("/payments/{payment}")
    Lifecycle.State payment(@PathVariable String merchant,@PathVariable String payment) { return engine.state(merchant,payment); }

    @GetMapping("/operations/{operation}")
    Lifecycle.Result op(@PathVariable String merchant,@PathVariable String operation) { return engine.poll(merchant,operation); }

    @PostMapping("/operations/{operation}/recover")
    Lifecycle.Result recover(@PathVariable String merchant,@PathVariable String operation) { return engine.recover(merchant,operation); }

    @PostMapping("/demo/relay")
    Map<String,Object> relay(@PathVariable String merchant,@RequestParam(defaultValue="false") boolean loseAck) {
        return engine.relay(merchant,loseAck);
    }

    @GetMapping("/demo/audit")
    Lifecycle.Audit audit(@PathVariable String merchant) {
        if (!"demo-merchant".equals(merchant)) throw new Lifecycle.Rejected(404,"unknown merchant");
        return engine.audit();
    }

    @ExceptionHandler(Lifecycle.Rejected.class)
    ResponseEntity<Map<String,String>> problem(Lifecycle.Rejected e) {
        return ResponseEntity.status(e.status).body(Map.of("error",e.getMessage()));
    }
}
