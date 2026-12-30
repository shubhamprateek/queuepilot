"use strict";
const byId=id=>document.getElementById(id);
const key=byId("key"), kind=byId("kind"), input=byId("input"), failures=byId("fail-attempts");
const form=byId("job-form"), submit=byId("submit"), submitState=byId("submit-state");
const queueState=byId("queue-state"), redriveState=byId("redrive-state"), jobs=byId("jobs"), counts=byId("counts"), filter=byId("filter");
const diagnosticsValues=byId("diagnostics-values");
const names={queued:"Queued",running:"Running",succeeded:"Succeeded",dead_letter:"Dead letter"};
const expanded=new Set();
let snapshot=null, snapshotText="", refreshFailed=false, refreshing=false, refreshAgain=false, sending=false, redriving=false;
function freshKey(){
 const bytes=new Uint8Array(12);
 crypto.getRandomValues(bytes);
 key.value="demo-"+Array.from(bytes,v=>v.toString(16).padStart(2,"0")).join("");
}
byId("new-key").onclick=freshKey;
byId("sample").onclick=()=>{
 kind.value="word_count";input.value="QueuePilot counts these five words";failures.value="1";freshKey();
 submitState.textContent="Synthetic sample loaded. Submit when ready.";
};
freshKey();
input.value="one two three four five";
function element(tag,text,css){
 const node=document.createElement(tag);node.textContent=text;
 if(css)node.className=css;return node;
}
function stamp(value){
 const d=new Date(value);return Number.isFinite(d.getTime())&&d.getUTCFullYear()>1?d.toLocaleString():"—";
}
// Diagnostics use the immutable server snapshot. Avoid computing ages from
// browser or receiver clocks, which can disagree with the shared database.
function diagnosticStamp(value,count){
 if(!count)return "No jobs";
 return value===null?"Unavailable":stamp(value);
}
function renderDiagnostics(data){
 diagnosticsValues.replaceChildren();
 if(data.diagnostics===undefined){
  diagnosticsValues.append(element("dt","Diagnostics"),element("dd","Unavailable on this server version."));
  return;
 }
 const d=data.diagnostics;
 for(const [label,value] of [
  ["Queued retries (attempted in this run)",String(d.queued_retries)],
  ["Oldest queued job first submitted",diagnosticStamp(d.oldest_queued_created,d.queued)],
  ["Earliest recorded eligibility",diagnosticStamp(d.earliest_available,d.queued)],
  ["Oldest recorded running claim",diagnosticStamp(d.oldest_running_claim,d.running)],
  ["Earliest recorded lease expiry",diagnosticStamp(d.earliest_lease_expiry,d.running)]
 ]){
  diagnosticsValues.append(element("dt",label),element("dd",value));
 }
}
function validDiagnostics(data){
 if(data.diagnostics===undefined)return true; // older servers remain usable
 const d=data.diagnostics;
 if(!d||typeof d!=="object"||Array.isArray(d))return false;
 const queued=data.jobs.filter(j=>j.state==="queued"),running=data.jobs.filter(j=>j.state==="running");
 if(d.queued!==queued.length||d.running!==running.length||
    d.queued_retries!==queued.filter(j=>j.attempts>0).length)return false;
 return [
  [d.oldest_queued_created,queued.length],[d.earliest_available,queued.length],
  [d.oldest_running_claim,running.length],[d.earliest_lease_expiry,running.length]
 ].every(([value,count])=>value===null||(count>0&&typeof value==="string"&&stamp(value)!=="—"));
}
function render(){
 if(!snapshot)return;
 const focus=document.activeElement;
 const focusedID=focus?.dataset?.job;
 for(const detail of jobs.querySelectorAll("details[data-job]")){
  if(detail.open)expanded.add(detail.dataset.job);else expanded.delete(detail.dataset.job);
 }
 counts.replaceChildren();
 const grouped={queued:0,running:0,succeeded:0,dead_letter:0};
 for(const j of snapshot.jobs)grouped[j.state]++;
 for(const [state,total] of Object.entries(grouped))counts.append(element("li",names[state]+": "+total));
 counts.append(element("li",snapshot.jobs.length+" / "+snapshot.capacity+" retained"));
 renderDiagnostics(snapshot);
 jobs.replaceChildren();
 const shown=snapshot.jobs.filter(j=>!filter.value||j.state===filter.value).slice().reverse();
 if(!shown.length)jobs.append(element("p",snapshot.jobs.length?"No matching jobs.":"No jobs yet."));
 for(const job of shown){
  const card=element("article","");
  card.append(element("h3","Job #"+job.id+" · "+job.spec.kind));
  card.append(element("span",names[job.state],"badge "+job.state));
  card.append(element("p","Attempts "+job.attempts+" / "+snapshot.max_attempts+" · Total attempts "+job.total_attempts+" · Redrives "+job.redrives+" / "+snapshot.max_redrives));
  card.append(element("p","Updated: "+stamp(job.updated),"muted"));
  if(job.state==="queued")card.append(element("p","Eligible at "+stamp(job.available)));
  if(job.state==="running")card.append(element("p","Lease ends "+stamp(job.lease_until)));
  if(job.state==="succeeded")card.append(element("p","Count: "+job.result));
  if(job.error)card.append(element("p",job.error));
  const detail=element("details","");detail.dataset.job=String(job.id);detail.open=expanded.has(detail.dataset.job);
  const summary=element("summary","Inspect synthetic input & key");summary.dataset.job=String(job.id)+":summary";
  detail.append(summary,element("p","Key: "+job.idempotency_key),element("pre",job.spec.input));
  card.append(detail);
  if(job.state==="dead_letter"&&job.redrives<snapshot.max_redrives){
   const button=element("button","Redrive job","secondary");button.type="button";button.dataset.job=String(job.id)+":redrive";
   button.disabled=redriving;button.onclick=()=>redrive(job.id,job.version);
   card.append(button);
  }
  jobs.append(card);
 }
 if(focusedID){
  const replacement=Array.from(jobs.querySelectorAll("button[data-job],summary[data-job]")).find(e=>e.dataset.job===focusedID);
  (replacement||filter).focus();
 }
}
async function readJSON(response){
 const data=await response.json();
 if(!response.ok)throw Error(typeof data.error==="string"?data.error:"Request failed");
 return data;
}
function validSnapshot(data){
 if(!data||!Array.isArray(data.jobs)||!Number.isSafeInteger(data.capacity)||data.capacity<1||data.jobs.length>data.capacity||!Number.isSafeInteger(data.max_attempts)||!Number.isSafeInteger(data.max_redrives))return false;
 const ids=new Set();
 return data.jobs.every(j=>{
  if(!j||!Number.isSafeInteger(j.id)||j.id<1||ids.has(j.id)||!Object.hasOwn(names,j.state)||typeof j.spec?.input!=="string"||typeof j.spec?.kind!=="string"||typeof j.idempotency_key!=="string"||!Number.isSafeInteger(j.attempts)||!Number.isSafeInteger(j.total_attempts)||!Number.isSafeInteger(j.redrives)||!Number.isSafeInteger(j.version))return false;
  if(j.state==="succeeded"&&!Number.isSafeInteger(j.result))return false;
  ids.add(j.id);return true;
 });
}
async function refresh(force=false){
 if(refreshing){if(force)refreshAgain=true;return}
 refreshing=true;
 try {
  const data=await readJSON(await fetch("/api/jobs",{cache:"no-store"}));
  if(!validSnapshot(data)||!validDiagnostics(data))throw Error("Invalid queue response");
  const serialized=JSON.stringify(data);
  if(serialized!==snapshotText){
   snapshot=data;snapshotText=serialized;render();
   queueState.textContent="Queue data changed at "+new Date().toLocaleTimeString();
  }else if(refreshFailed){queueState.textContent="Queue is reachable again. Data unchanged."}
  refreshFailed=false;
 }catch{
  refreshFailed=true;queueState.textContent="Unable to refresh. The last loaded queue, if any, is still shown.";
 }
 finally{
  refreshing=false;
  if(refreshAgain){refreshAgain=false;await refresh()}
 }
}
async function redrive(id,version){
 if(redriving)return;
 redriving=true;render();
 try{
  const data=await readJSON(await fetch("/api/jobs/"+id+"/redrive",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({version})}));
  if(data?.job?.id!==id||data.job.state!=="queued")throw Error("Redrive response could not be verified");
  redriveState.textContent="Redrove job #"+id+".";
 }catch(e){redriveState.textContent=e.message+"; refresh before trying again."}
 finally{redriving=false;await refresh(true);render()}
}
form.onsubmit=async e=>{
 e.preventDefault();
 if(sending)return;
 const body={kind:kind.value,input:input.value,fail_attempts:Number(failures.value)};
 const sentKey=key.value;
 if(!/^[A-Za-z0-9._-]{1,64}$/.test(sentKey)){submitState.textContent="Enter a valid key.";key.focus();return}
 const bytes=new TextEncoder().encode(body.input).length;
 if(bytes<1||bytes>4096){submitState.textContent="Enter 1–4096 UTF-8 bytes.";input.focus();return}
 sending=true;submit.disabled=true;
 try{
  const response=await fetch("/api/jobs",{method:"POST",headers:{"Content-Type":"application/json","Idempotency-Key":sentKey},body:JSON.stringify(body)});
  const data=await readJSON(response);
  if(!Number.isSafeInteger(data?.job?.id)||data.job.idempotency_key!==sentKey||typeof data.reused!=="boolean"||response.status!==(data.reused?200:201))throw Error("Submission response could not be verified");
  submitState.textContent=(data.reused?"Found existing job #":"Created job #")+data.job.id+". The key was retained.";
 }catch(e){submitState.textContent=e.message+". If uncertain, refresh and retry only with the same key and input."}
 finally{sending=false;submit.disabled=false;await refresh(true)}
};
filter.onchange=render;
byId("refresh").onclick=()=>refresh(true);
setInterval(()=>{if(byId("auto").checked&&!document.hidden)refresh()},1000);
refresh();
