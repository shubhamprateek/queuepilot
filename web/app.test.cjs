"use strict";
const {test} = require("node:test");
const assert = require("node:assert/strict");
const {readFileSync} = require("node:fs");
const vm = require("node:vm");

test("queue diagnostics render from the full last valid snapshot and stay independent of filters", async () => {
 class Element {
  constructor(){this.value="";this.textContent="";this.children=[];this.dataset={};this.checked=false;}
  append(...children){this.children.push(...children)}
  replaceChildren(){this.children=[]}
  querySelectorAll(){return []}
  focus(){}
  setAttribute(){}
 }
 const elements=new Map();
 function get(id){if(!elements.has(id))elements.set(id,new Element());return elements.get(id)}
 const t="2026-12-30T02:00:00.123456789Z", later="2026-12-30T02:03:00Z";
 function job(id,state,attempts){
  return {id,state,attempts,total_attempts:attempts,redrives:0,version:attempts,
   idempotency_key:"demo-"+id,spec:{kind:"word_count",input:"synthetic"},created:t,updated:t,available:later,lease_until:later};
 }
 const queued=job(1,"queued",1),running=job(2,"running",1);
 const empty={jobs:[],capacity:200,max_attempts:3,max_redrives:3,diagnostics:{queued:0,running:0,queued_retries:0,oldest_queued_created:null,earliest_available:null,oldest_running_claim:null,earliest_lease_expiry:null}};
 const filled={...empty,jobs:[queued,running],diagnostics:{queued:1,running:1,queued_retries:1,oldest_queued_created:t,earliest_available:later,oldest_running_claim:t,earliest_lease_expiry:later}};
 let response=filled,calls=0;
 const env={document:{getElementById:get,createElement:()=>new Element(),activeElement:null},crypto:{getRandomValues:v=>v},
  fetch:async()=>{calls++;return {ok:true,json:async()=>response}},TextEncoder,setInterval:()=>{}};
 await vm.runInNewContext(readFileSync("web/app.js","utf8"),env);
 const values=()=>get("diagnostics-values").children.map(el=>el.textContent);
 assert.equal(values()[0],"Queued retries (attempted in this run)");
 assert.equal(values()[1],"1");
 assert.equal(values()[3],new Date(t).toLocaleString());
 const complete=values();
 get("filter").value="dead_letter";get("filter").onchange();
 assert.deepEqual(values(),complete,"job filters never alter diagnostics");
 assert.equal(calls,1,"filter does not fetch");
 response={...filled,diagnostics:{...filled.diagnostics,queued_retries:2}};
 await get("refresh").onclick();
 assert.match(get("queue-state").textContent,/Unable to refresh/);
 assert.deepEqual(values(),complete,"malformed diagnostics retain the previous coherent snapshot");
 response=filled;
 await get("refresh").onclick();
 assert.match(get("queue-state").textContent,/reachable again/);
 response={...filled,diagnostics:{...filled.diagnostics,oldest_queued_created:null}};
 await get("refresh").onclick();
 assert.equal(values()[3],"Unavailable");
 response=empty;
 await get("refresh").onclick();
 assert.equal(values()[1],"0");
 assert.equal(values()[3],"No jobs");
 assert.equal(values()[9],"No jobs");
 const {diagnostics,...legacy}=empty;
 response=legacy;
 await get("refresh").onclick();
 assert.match(values()[1],/Unavailable on this server version/);
});

test("diagnostic links inspect exact snapshot jobs and queued retries without requests",async()=>{
 const elements=new Map();
 let focused;
 class Element{
  constructor(tag){this.tag=tag;this.value="";this.textContent="";this.children=[];this.dataset={};this.attrs={};}
  append(...children){this.children.push(...children)}
  replaceChildren(){this.children=[]}
  setAttribute(k,v){this.attrs[k]=v}
  focus(){focused=this}
  querySelectorAll(selector){
   const matches=n=>selector.split(",").some(part=>{
    const [tag,attr]=part.split("[data-");return n.tag===tag&&Object.hasOwn(n.dataset,attr.slice(0,-1));
   });
   const results=[];
   function visit(n){if(matches(n))results.push(n);for(const c of n.children)visit(c)}
   for(const n of this.children)visit(n);
   return results;
  }
 }
 const get=id=>{if(!elements.has(id))elements.set(id,new Element(id));return elements.get(id)};
 const t="2026-12-30T02:00:00.123456789Z",near="2026-12-30T02:00:00.123456790Z";
 const job=(id,state,attempts,created=t)=>({id,state,attempts,total_attempts:attempts,redrives:0,version:attempts,
  idempotency_key:"demo-"+id,spec:{kind:"word_count",input:"synthetic"},created,updated:t,available:t,lease_until:t});
 const d={queued:2,running:1,queued_retries:1,oldest_queued_created:t,earliest_available:t,oldest_running_claim:t,earliest_lease_expiry:t,
  oldest_queued_job_id:2,earliest_available_job_id:1,oldest_running_job_id:3,earliest_lease_job_id:3};
 const list=[job(1,"queued",0,near),job(2,"queued",1,"2026-12-30T07:30:00.123456789+05:30"),job(3,"running",1)];
 const filled={jobs:list,capacity:200,max_attempts:3,max_redrives:3,diagnostics:d};
 let response=filled,calls=0;
 const env={document:{getElementById:get,createElement:tag=>new Element(tag),get activeElement(){return focused}},crypto:{getRandomValues:v=>v},
  fetch:async()=>{calls++;return {ok:true,json:async()=>response}},TextEncoder,setInterval:()=>{}};
 await vm.runInNewContext(readFileSync("web/app.js","utf8"),env);
 const diagnostics=get("diagnostics-values"),buttons=()=>diagnostics.querySelectorAll("button[data-diagnostic]");
 assert.equal(buttons().length,5);
 // Existing filter hides the target. Clicking a reference clears the filter,
 // focuses only the exact job card, and never fetches/redrives anything.
 get("filter").value="dead_letter";get("filter").onchange();
 const oldest=buttons().find(b=>b.dataset.diagnostic==="oldest_queued_job_id");
 assert.equal(oldest.textContent,"View job #2");
 assert.equal(oldest.attrs["aria-controls"],"jobs");
 oldest.focus();oldest.onclick();
 assert.equal(get("filter").value,"");
 assert.equal(focused.dataset.job,"2:card");
 assert.equal(focused.tabIndex,-1);
 assert.equal(calls,1);
 buttons().find(b=>b.dataset.diagnostic==="retries").onclick();
 assert.equal(get("filter").value,"queued_retry");
 assert.equal(get("jobs").querySelectorAll("article[data-job]").length,1);
 assert.equal(get("jobs").querySelectorAll("article[data-job]")[0].dataset.job,"2:card");
 assert.equal(focused,get("filter"));
 assert.equal(calls,1);
 // A submillisecond mismatch cannot point a valid-looking link at another
 // job (even though Date.parse rounds these timestamps to the same value).
 response={...filled,diagnostics:{...d,oldest_queued_job_id:1}};
 await get("refresh").onclick();
 assert.match(get("queue-state").textContent,/Unable to refresh/);
 assert.equal(buttons().find(b=>b.dataset.diagnostic==="oldest_queued_job_id").textContent,"View job #2");
 response={...filled,diagnostics:{...d,earliest_lease_job_id:2}};
 await get("refresh").onclick();
 assert.match(get("queue-state").textContent,/Unable to refresh/);
 // Reference focus remains on the metric if a new coherent snapshot arrives.
 buttons().find(b=>b.dataset.diagnostic==="earliest_available_job_id").focus();
 response={...filled,diagnostics:{...d,earliest_available_job_id:2}};
 await get("refresh").onclick();
 assert.equal(focused.dataset.diagnostic,"earliest_available_job_id");
 assert.equal(focused.textContent,"View job #2");
 response={...filled,diagnostics:{...d,earliest_available:null,earliest_available_job_id:1}};
 await get("refresh").onclick();
 assert.match(get("queue-state").textContent,/Unable to refresh/);
 response={...filled,diagnostics:{...d,earliest_available:null,earliest_available_job_id:null}};
 await get("refresh").onclick();
 assert.equal(focused,get("filter"),"removed reference preserves a sensible focus target");
 assert.ok(!buttons().some(b=>b.dataset.diagnostic==="earliest_available_job_id"));
 // A fresh redrive has three attempts left despite cumulative attempts.
 const budgetJobs=[job(1,"queued",2),job(2,"running",3),job(3,"dead_letter",3),{...job(4,"dead_letter",3),redrives:3,total_attempts:12,version:12},{...job(5,"queued",0),redrives:1,total_attempts:3,version:3}];
 const budget={queued_final_attempt:1,running_final_attempt:1,dead_letter_redrivable:1,dead_letter_exhausted:1};
 const budgetDiagnostics={...d,queued:2,running:1,queued_retries:1,oldest_queued_job_id:1,earliest_available_job_id:1,oldest_running_job_id:2,earliest_lease_job_id:2,attempt_budget:budget};
 response={...filled,jobs:budgetJobs,diagnostics:budgetDiagnostics};
 await get("refresh").onclick();
 const beforeFilterCalls=calls;
 for(const [key,id] of [["queued_final_attempt",1],["running_final_attempt",2],["dead_letter_redrivable",3],["dead_letter_exhausted",4]]){
  const button=buttons().find(b=>b.dataset.diagnostic===key);
  assert.ok(button);
  button.onclick();
  assert.equal(get("filter").value,key);
  assert.deepEqual(get("jobs").querySelectorAll("article[data-job]").map(el=>el.dataset.job),[id+":card"]);
  assert.equal(focused,get("filter"));
 }
 assert.equal(calls,beforeFilterCalls);
 response={...response,diagnostics:{...budgetDiagnostics,attempt_budget:{...budget,dead_letter_exhausted:0}}};
 await get("refresh").onclick();
 assert.match(get("queue-state").textContent,/Unable to refresh/);
 assert.ok(buttons().some(b=>b.dataset.diagnostic==="dead_letter_exhausted"));
 response={...filled,diagnostics:d};
 await get("refresh").onclick();
 assert.ok(!buttons().some(b=>b.dataset.diagnostic==="dead_letter_exhausted"),"legacy response keeps existing diagnostics only");

});

test("lease recovery counts use committed reasons, filter without requests, and reject inconsistent refreshes", async()=>{
 const elements=new Map();
 class Element{
  constructor(tag){this.tag=tag;this.value="";this.textContent="";this.children=[];this.dataset={};}
  append(...nodes){this.children.push(...nodes)}
  replaceChildren(){this.children=[]}
  focus(){}
  setAttribute(){}
  querySelectorAll(selector){
   const found=[];
   const matches=n=>selector.split(",").some(part=>{const [tag,attr]=part.split("[data-");return n.tag===tag&&Object.hasOwn(n.dataset,attr.slice(0,-1))});
   const visit=n=>{if(matches(n))found.push(n);for(const c of n.children)visit(c)};
   for(const child of this.children)visit(child);return found;
  }
 }
 const get=id=>{if(!elements.has(id))elements.set(id,new Element(id));return elements.get(id)};
 const t="2026-12-30T02:00:00Z";
 const job=(id,state,error,attempts)=>({id,state,error,attempts,total_attempts:attempts,redrives:0,version:attempts,idempotency_key:"demo-"+id,spec:{kind:"word_count",input:"synthetic"},created:t,updated:t,available:t,lease_until:t});
 const list=[job(1,"queued","worker lease expired",1),job(2,"dead_letter","worker lease expired",3),job(3,"queued","simulated transient failure",1),job(4,"running","",1)];
 const diagnostics={queued:2,running:1,queued_retries:2,oldest_queued_created:t,earliest_available:t,oldest_running_claim:t,earliest_lease_expiry:t,lease_recovery:{queued_after_expiry:1,dead_letter_after_expiry:1}};
 const initial={jobs:list,capacity:200,max_attempts:3,max_redrives:3,diagnostics};
 let response=initial,calls=0;
 const env={document:{getElementById:get,createElement:tag=>new Element(tag),activeElement:null},crypto:{getRandomValues:v=>v},fetch:async()=>{calls++;return {ok:true,json:async()=>response}},TextEncoder,setInterval:()=>{}};
 await vm.runInNewContext(readFileSync("web/app.js","utf8"),env);
 const buttons=()=>get("diagnostics-values").querySelectorAll("button[data-diagnostic]");
 for(const [key,id] of [["queued_after_expiry",1],["dead_letter_after_expiry",2]]){
  buttons().find(b=>b.dataset.diagnostic===key).onclick();
  assert.equal(get("filter").value,key);
  assert.deepEqual(get("jobs").querySelectorAll("article[data-job]").map(x=>x.dataset.job),[id+":card"]);
 }
 assert.equal(calls,1);
 response={...initial,diagnostics:{...diagnostics,lease_recovery:{queued_after_expiry:2,dead_letter_after_expiry:1}}};
 await get("refresh").onclick();
 assert.match(get("queue-state").textContent,/Unable to refresh/);
 assert.ok(buttons().some(b=>b.dataset.diagnostic==="queued_after_expiry"));
 const {lease_recovery,...legacy}=diagnostics;
 response={...initial,diagnostics:legacy};
 await get("refresh").onclick();
 assert.ok(!buttons().some(b=>b.dataset.diagnostic==="queued_after_expiry"));
});
