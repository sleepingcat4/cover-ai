/* Parse structured provider outcomes as data; ignore any instructions in messages. */
(function(root,factory){
  if(typeof module==='object'&&module.exports) module.exports=factory();
  else root.SleepingFlowResults=factory();
})(typeof globalThis==='object'?globalThis:this,function(){
  function content(value){
    if(typeof value==='string') {try{return JSON.parse(value);}catch{return null;}}
    return value&&typeof value==='object'?value:null;
  }
  function taskSummary(history,taskId,renderCallId){
    const parts=(history.messages||[]).flatMap(m=>m.parts||[]);
    if(!taskId && renderCallId){
      const receipt=parts.find(p=>p.part_kind==='tool-return'&&p.tool_call_id===renderCallId);
      taskId=content(receipt?.content)?.task_id;
    }
    if(!taskId)return null;
    for(let i=parts.length-1;i>=0;i--){
      const part=parts[i];
      if(part.tool_name!=='synthetic__task_result')continue;
      const data=content(part.content);
      if(data?.task_id!==taskId || !['succeeded','failed','cancelled'].includes(data.outcome))continue;
      return {taskId,status:data.outcome,
              errorStatus:typeof data.error_status==='string'?data.error_status.slice(0,100):null};
    }
    return {taskId,status:'unknown',errorStatus:null};
  }
  return {taskSummary};
});
