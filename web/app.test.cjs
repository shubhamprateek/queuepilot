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
