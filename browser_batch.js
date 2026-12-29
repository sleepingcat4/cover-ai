/* Browser-resident Flow client. Authentication stays inside Flow's own SDK. */
(() => {
  if (window.sleepingAiBatch?.running) return;
  const previousWorker = window.sleepingAiBatch?.worker;
  const bridge = 'http://127.0.0.1:19451';
  const sessionId = location.pathname.split('/')[2];
  if (!sessionId) throw Error('Open the intended Flow session before starting the batch.');
  let requireModule;
  window.webpackChunk_N_E.push([[Date.now()], {}, r => requireModule = r]);
  const authClient = requireModule(26576).S();
  const state = window.sleepingAiBatch = {running:true, active:0, successes:0, failures:0, phase:'starting', worker:previousWorker||crypto.randomUUID()};
  const inflight = new Set();
  let submitChain=Promise.resolve(), nextSubmitAt=0;
  let historyCache=null,historyAt=0,historyPending=null;
  const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
  async function local(path, data) {
    const r = await fetch(bridge + path, {method:'POST', headers:{'Content-Type':'application/json'},
                                         body:JSON.stringify(data)});
    if (!r.ok) throw new Error('Coordinator HTTP '+r.status);
    return r.json();
  }
  async function api(path, body) {
    const a = await authClient.auth.getSession();
    if (!a.data.session) throw new Error('Flow login required');
    const r = await fetch('/__api'+path, {
      method:body === undefined ? 'GET' : 'POST', cache:'no-store',
      headers:{Authorization:'Bearer '+a.data.session.access_token,
               ...(body === undefined ? {} : {'Content-Type':'application/json'})},
      ...(body === undefined ? {} : {body:JSON.stringify(body)})});
    if (!r.ok) {
      const error=Object.assign(new Error('Flow HTTP '+r.status),{status:r.status});
      if(r.status===429) {
        const header=r.headers.get('Retry-After');
        error.retryAfter=Math.max(90,Number(header)||((Date.parse(header)-Date.now())/1000)||0);
        nextSubmitAt=Math.max(nextSubmitAt,Date.now()+error.retryAfter*1000);
      }
      throw error;
    }
    return r;
  }
  async function balance() {
    return (await (await api('/billing/credits')).json()).data.credits_remaining;
  }
  async function finalTask(job){
    if(!historyCache || Date.now()-historyAt>45000){
      if(!historyPending)historyPending=(async()=>{
        historyCache=await (await api('/mono/conversations/'+sessionId)).json();
        historyAt=Date.now();
      })().finally(()=>{historyPending=null;});
      await historyPending;
    }
    return window.SleepingFlowResults.taskSummary(historyCache,job.task_id,job.render_call_id);
  }
  async function event(job, changes) {
    const r=await local('/event', {id:job.id, ...changes});
    if (r.stop) throw Object.assign(Error(r.stop),{alreadyFailed:true});
    Object.assign(job,changes);
    return r;
  }
  async function toolResult(jobId, callId) {
    // GET reconnection is safe; never repeat a submission POST automatically.
    for (let attempt=0; attempt<4; attempt++) {
      const r = await api('/messages/'+jobId+'/stream?last_id=0');
      const reader = r.body.getReader(), decoder = new TextDecoder();
      let buffer = '', result = null;
      const deadline = Date.now()+180000;
      try {
        while (Date.now()<deadline) {
          const item = await Promise.race([reader.read(), sleep(60000).then(()=>{throw Error('Stream idle timeout');})]);
          if (item.done) break;
          buffer += decoder.decode(item.value,{stream:true});
          const blocks = buffer.split(/\r?\n\r?\n/); buffer=blocks.pop();
          for (const block of blocks) {
            const lines=block.split(/\r?\n/);
            const kind=lines.find(l=>l.startsWith('event:'))?.slice(6).trim();
            const text=lines.filter(l=>l.startsWith('data:')).map(l=>l.slice(5).trimStart()).join('\n');
            if (!text) continue;
            const value=JSON.parse(text);
            if (kind==='error') throw Object.assign(Error(value.message||'Flow tool error'),{providerFailure:true});
            for (const part of value.parts||[]) {
              if (part.part_kind==='tool-return' && part.tool_call_id===callId) {
                result=typeof part.content==='string' ? JSON.parse(part.content) : part.content;
              }
            }
            if (result) return result;
          }
        }
      } catch (error) {
        if (error.providerFailure || attempt===3) throw error;
      } finally { reader.cancel().catch(()=>{}); }
      await sleep(3000*(attempt+1));
    }
    throw Error('Tool result missing; submission not repeated');
  }
  async function submit(job, step, toolName, args) {
    const callKey=step+'_call_id', jobKey=step+'_job_id';
    if (!job[jobKey]) {
      // Persist the intent before the paid request, preventing duplicate POSTs after restart.
      if (job.state===step+'_submitting') throw Error('Ambiguous submission requires reconciliation');
      const callId=job[callKey]||crypto.randomUUID();
      const send=submitChain.then(async()=>{
        while(Date.now()<nextSubmitAt) await sleep(Math.min(6000,nextSubmitAt-Date.now()));
        nextSubmitAt=Date.now()+6000;
        await event(job,{state:step+'_submitting',[callKey]:callId});
        return api('/mono/tool-call',{
        conversation_id:sessionId,
        part:{tool_name:toolName,args,part_kind:'tool-call',tool_call_id:callId},
        client_context:{current_song_id:null,song_queue:[],selected_model:'Lyria 4',
          lyrics_id_map:{},ghostwriter_version:'standard',onboarding_variant:null,
          client_platform:'web',supports_ab_comparison:false}});
      });
      submitChain=send.catch(()=>{});
      const r=await send;
      const receipt=await r.json();
      if (!receipt.job_id) throw Error('Submission returned no job ID');
      await event(job,{state:step+'_accepted',[jobKey]:receipt.job_id});
      job[jobKey]=receipt.job_id;
    }
    return toolResult(job[jobKey],job[callKey]);
  }
  async function run(job) {
    let plan;
    if (!job.song_plan_id) {
      plan=await submit(job,'plan','lyria__write_song_plan',{
        user_intent:job.prompt,reference_clip_ids:[],region_edits:[],title:job.title});
      if (!plan.song_plan_id) throw Error('No song plan returned');
      await event(job,{state:'plan_ready',song_plan_id:plan.song_plan_id,plan});
      job.song_plan_id=plan.song_plan_id;
    }
    if (!job.clip_id) {
      const output=await submit(job,'render','lyria__generate_song_async',{
        song_plan_id:job.song_plan_id,prompt_strength:1});
      if (!output.clip_id) throw Error('No generated clip ID returned');
      await event(job,{state:'rendering',clip_id:output.clip_id,receipt:output});
      job.clip_id=output.clip_id;
      job.task_id=output.task_id||output.operation_id;
    }
    const pollingStarted=Date.now();
    const deadline=Date.now()+20*60*1000;
    while (Date.now()<deadline) {
      const response=await (await api('/clips',{clip_ids:[job.clip_id]})).json();
      const clip=Array.isArray(response.clips) ? response.clips.find(c=>c.id===job.clip_id) : response.clips?.[job.clip_id];
      if (clip?.duration?.status==='completed' && clip.audio_url) {
        const selected=Object.fromEntries(['id','op_id','op_type','duration','lyrics','title','song_plan_id',
          'created_at','short_description','medium_description','audio_url','wav_url','has_cid_match'].map(k=>[k,clip[k]]));
        await event(job,{state:'ready',clip:selected});
        state.successes++; return;
      }
      if (['failed','error','cancelled'].includes(clip?.duration?.status) || clip?.operation?.status==='failed') throw Error('Render failed');
      if(Date.now()-pollingStarted>=30000){
        const outcome=await finalTask(job);
        if(outcome && ['failed','cancelled'].includes(outcome.status)){
          throw Object.assign(Error('Flow render '+outcome.status+': '+(outcome.errorStatus||'provider_failure')),
                              {providerFailure:true});
        }
      }
      await sleep(12000);
    }
    throw Error('Render timeout; saved clip can be resumed without another submission');
  }
  async function tick() {
    while (state.running) {
      try {
        const credits=await balance();
        const response=await local('/claim',{balance:credits,active:state.active,worker:state.worker,inflight:[...inflight]});
        state.phase=response.phase;
        if (response.job) {
          const job=response.job;
          inflight.add(job.id);
          state.active++;
          run(job).catch(async error=>{
            state.failures++;
            if(error.status===429) {
              let resume=job.state;
              if(resume==='plan_submitting') resume='claimed';
              if(resume==='render_submitting') resume='plan_ready';
              try {await event(job,{state:'rate_limited',resume_state:resume,retry_after:error.retryAfter||90,error:'Flow rate limit; waiting before retry'});}
              catch {state.running=false;}
              return;
            }
            // Preserve receipts server-side, skip this input, and keep the queue moving.
            // Never repeat an uncertain paid submission.
            try { if(!error.alreadyFailed) await event(job,{state:'failed',error:error.message}); }
            catch { state.running=false; }
          }).finally(()=>{state.active--;inflight.delete(job.id);});
          await sleep(1500);
        } else {
          if (response.phase==='complete' || response.phase==='stopped') state.running=false;
          await sleep(6000);
        }
      } catch (error) {
        state.phase='connection_paused';
        state.lastError=error.message;
        await sleep(15000);
      }
    }
  }
  tick();
  console.log('Sleeping AI batch started. Auth remains in Flow; window.sleepingAiBatch shows progress.');
})();
