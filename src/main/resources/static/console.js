"use strict";
const M="/v1/merchants/demo-merchant";
const el=(id)=>document.getElementById(id);
let checkout, op=null, phase=0, busy=false;
const phases={authorize:0,capture:1,poll:2,retry:2,refund:3};
function sync(){
  for(const [id,p] of Object.entries(phases)) el(id).disabled=busy||phase!==p;
  el("reset").disabled=busy;
}
function reset(){
  checkout="desk-"+crypto.randomUUID();
  op=null; phase=0;
  el("events").replaceChildren();
  el("status").textContent="Ready for a fresh demo checkout.";
  el("snapshot").textContent="No payment started.";
  sync();
}
async function request(path,opts={},expected=200){
  const response=await fetch(M+path,opts);
  const result=await response.json();
  const entry=document.createElement("li");
  entry.textContent=[response.status,opts.method||"GET",path,result.operationId||"",result.state||""].join(" ");
  el("events").append(entry);
  if(response.status!==expected) throw Error(result.error||("Unexpected HTTP "+response.status));
  return result;
}
function post(kind,amount,fault="none",expected=200){
  return request("/payments/"+checkout+"/"+kind,{
    method:"POST",headers:{"Content-Type":"application/json","Idempotency-Key":checkout+"-"+kind,"X-Demo-Fault":fault},
    body:JSON.stringify({amountMinor:amount,currency:"USD"})
  },expected);
}
async function handle(fn){
  if(busy) return;
  busy=true; sync();
  try {
    el("status").textContent=await fn();
    el("snapshot").textContent=JSON.stringify(await request("/payments/"+checkout),null,2);
  } catch(e) { el("status").textContent=e.message; }
  finally { busy=false; sync(); }
}
el("authorize").onclick=()=>handle(async()=>{await post("authorize",12500);phase=1;return "Authorization finalized.";});
el("capture").onclick=()=>handle(async()=>{op=(await post("capture",9500,"processor-reply-lost",202)).operationId;phase=2;return "Outcome pending. The amount is reserved, not locally captured.";});
el("poll").onclick=()=>handle(async()=>{const r=await request("/operations/"+op);return "Polled read-only status: "+r.state;});
el("retry").onclick=()=>handle(async()=>{const r=await post("capture",9500);if(r.operationId!==op)throw Error("Unexpected operation ID");phase=3;return "Capture finalized with the original operation ID.";});
el("refund").onclick=()=>handle(async()=>{await post("refund",2000);phase=4;return "Refund finalized.";});
el("reset").onclick=reset;
reset();
