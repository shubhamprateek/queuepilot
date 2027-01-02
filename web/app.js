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
// Each reference is selected by the server at full timestamp precision.
const diagnosticFields=[
 ["Oldest queued job first submitted","oldest_queued_created","oldest_queued_job_id","queued","created"],
 ["Earliest recorded eligibility","earliest_available","earliest_available_job_id","queued","available"],
 ["Oldest recorded running claim","oldest_running_claim","oldest_running_job_id","running","updated"],
 ["Earliest recorded lease expiry","earliest_lease_expiry","earliest_lease_job_id","running","lease_until"]
];
// Each category is a predicate on the loaded snapshot, not a prediction.
const budgetFields=[
 ["Queued · one attempt left","queued_final_attempt",(j,d)=>j.state==="queued"&&j.attempts===d.max_attempts-1],
 ["Running final attempt","running_final_attempt",(j,d)=>j.state==="running"&&j.attempts===d.max_attempts],
 ["Dead letters with redrive budget","dead_letter_redrivable",(j,d)=>j.state==="dead_letter"&&j.redrives<d.max_redrives],
 ["Dead letters with no redrives left","dead_letter_exhausted",(j,d)=>j.state==="dead_letter"&&j.redrives>=d.max_redrives]
];
// Only committed last-error reasons are classified. Running leases, even if
// their recorded deadline is in the past, are not counted until recovery commits.
const leaseFields=[
 ["Queued after recorded lease expiry","queued_after_expiry",j=>j.state==="queued"&&j.error==="worker lease expired"],
 ["Dead letter after recorded lease expiry","dead_letter_after_expiry",j=>j.state==="dead_letter"&&j.error==="worker lease expired"]
];
const diagnosticGroups=[["attempt_budget",budgetFields],["lease_recovery",leaseFields]];
function diagnosticButton(label,key,action){
 const button=element("button",label,"secondary diagnostic-link");
 button.type="button";button.dataset.diagnostic=key;
 button.setAttribute("aria-controls","jobs");
 button.onclick=action;
 return button;
}
function viewJob(id){
 // The selected ID belongs to this immutable loaded snapshot, not a
 // live lease verdict. Show all jobs so the selected card cannot be filtered.
 filter.value="";
 render({restoreFocus:false});
 const card=Array.from(jobs.querySelectorAll("article[data-job]")).find(e=>e.dataset.job===String(id)+":card");
 (card||filter).focus();
}
function renderDiagnostics(data){
 diagnosticsValues.replaceChildren();
 if(data.diagnostics===undefined){
  diagnosticsValues.append(element("dt","Diagnostics"),element("dd","Unavailable on this server version."));
  return;
 }
 const d=data.diagnostics;
 const retries=element("dd",String(d.queued_retries));
 if(d.queued_retries>0)retries.append(diagnosticButton("Show queued retries","retries",()=>{
  filter.value="queued_retry";render({restoreFocus:false});filter.focus();
 }));
 diagnosticsValues.append(element("dt","Queued retries (attempted in this run)"),retries);
 for(const [label,timeKey,idKey,state] of diagnosticFields){
  const count=state==="queued"?d.queued:d.running;
  const value=element("dd",diagnosticStamp(d[timeKey],count));
  if(d[idKey]!=null)value.append(diagnosticButton("View job #"+d[idKey],idKey,()=>viewJob(d[idKey])));
  diagnosticsValues.append(element("dt",label),value);
 }
 for(const [group,fields] of diagnosticGroups){
  if(d[group]===undefined)continue;
  for(const [label,metricKey] of fields){
   const count=d[group][metricKey];
   const value=element("dd",String(count));
   if(count>0){
    const button=diagnosticButton("Show jobs",metricKey,()=>{
     filter.value=metricKey;render({restoreFocus:false});filter.focus();
    });
    button.setAttribute("aria-label","Show jobs: "+label);
    value.append(button);
   }
   diagnosticsValues.append(element("dt",label),value);
  }
 }
}
function sameRecordedTime(a,b){
 // Date.parse compares the instant only through milliseconds. Retain
 // fractional digits when checking a reference against the loaded job.
 if(typeof a!=="string"||typeof b!=="string"||!Number.isFinite(Date.parse(a))||Date.parse(a)!==Date.parse(b))return false;
 const fraction=s=>(s.match(/\.(\d+)(?:Z|[+-]\d{2}:\d{2})$/)?.[1]||"").padEnd(9,"0");
 return fraction(a)===fraction(b);
}
function validDiagnostics(data){
 if(data.diagnostics===undefined)return true; // older servers remain usable
 const d=data.diagnostics;
 if(!d||typeof d!=="object"||Array.isArray(d))return false;
 const queued=data.jobs.filter(j=>j.state==="queued"),running=data.jobs.filter(j=>j.state==="running");
 if(d.queued!==queued.length||d.running!==running.length||
    d.queued_retries!==queued.filter(j=>j.attempts>0).length)return false;
 for(const [group,fields] of diagnosticGroups){
  if(d[group]===undefined)continue;
  const metrics=d[group];
  if(!metrics||typeof metrics!=="object"||Array.isArray(metrics))return false;
  if(group==="attempt_budget"&&(data.max_attempts<1||data.max_redrives<0))return false;
  if(!fields.every(([,key,matches])=>metrics[key]===data.jobs.filter(j=>matches(j,data)).length))return false;
 }
 const hasReferences=diagnosticFields.some(([, , idKey])=>Object.hasOwn(d,idKey));
 for(const [,timeKey,idKey,state,jobTime] of diagnosticFields){
  const group=state==="queued"?queued:running,value=d[timeKey];
  if(value!==null&&!(group.length>0&&typeof value==="string"&&stamp(value)!=="—"))return false;
  if(!hasReferences)continue;
  const id=d[idKey];
  if(value===null){if(id!==null)return false;continue}
  if(!Number.isSafeInteger(id)||id<1||
     !group.some(job=>job.id===id&&sameRecordedTime(job[jobTime],value)))return false;
 }
 return true;
}
function render({restoreFocus=true}={}){
 if(!snapshot)return;
 const focus=restoreFocus?document.activeElement:null;
 const focusedID=focus?.dataset?.job;
 const focusedDiagnostic=focus?.dataset?.diagnostic;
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
 const metricFilter=diagnosticGroups.flatMap(([,fields])=>fields).find(([,key])=>key===filter.value);
 const shown=snapshot.jobs.filter(j=>metricFilter?metricFilter[2](j,snapshot):
  filter.value==="queued_retry"?j.state==="queued"&&j.attempts>0:!filter.value||j.state===filter.value).slice().reverse();
 if(!shown.length)jobs.append(element("p",snapshot.jobs.length?"No matching jobs.":"No jobs yet."));
 for(const job of shown){
  const card=element("article","");
  card.tabIndex=-1;card.dataset.job=String(job.id)+":card";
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
 if(focusedDiagnostic){
  const replacement=Array.from(diagnosticsValues.querySelectorAll("button[data-diagnostic]")).find(e=>e.dataset.diagnostic===focusedDiagnostic);
  (replacement||filter).focus();
 }else if(focusedID){
  const replacement=Array.from(jobs.querySelectorAll("article[data-job],button[data-job],summary[data-job]")).find(e=>e.dataset.job===focusedID);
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
