import { randomUUID } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync, renameSync } from 'node:fs';
import { dirname } from 'node:path';
import { SOUND_CATALOG } from './sound-catalog.js';

const ID=/^[A-Za-z0-9_-]{8,80}$/;
const text=(value,max=400)=>String(value||'').replace(/[\u0000-\u0008\u000b-\u001f\u007f]/g,'').trim().slice(0,max);
const fail=(error,status=400)=>({error,status});

// Moderators authorize announcements. Visitors explicitly opt in through the
// current terms screen; visibility is checked for each individual browser tab.
export class SiteMedia {
  constructor({auth,online,role,send,restricted,onRestrict=()=>{},file='',videos,catalog=SOUND_CATALOG,clock=Date.now}){
    Object.assign(this,{auth,online,role,send,restricted,onRestrict,file,videos,catalog,clock});
    this.sessions=new Map();this.timeouts=new Map();this.rates=new Map();this.sounds=new Map();this.broadcast=null;this.broadcastRevision=0;this.storageError='';
    if(file)try{const saved=JSON.parse(readFileSync(file,'utf8'));if(saved.version!==1||!Array.isArray(saved.timeouts))throw Error('Invalid state');for(const row of saved.timeouts)if(ID.test(row.id)&&Number.isSafeInteger(row.until)&&row.until>clock())this.timeouts.set(row.id,{id:row.id,name:text(row.name,24),reason:text(row.reason),until:row.until});}catch(error){if(error.code!=='ENOENT')this.storageError='Website timeouts could not be read. Restore the saved state before changing them.';}
  }
  moderator(token,id){if(this.isTimedOut(id)||this.restricted(id))return null;const session=this.auth(token,id);return ['owner','admin'].includes(session?.role)?session:null;}
  isTimedOut(id){return (this.timeouts.get(id)?.until||0)>this.clock();}
  stateFor(id){const row=this.timeouts.get(id);return {timeoutUntil:row&&row.until>this.clock()?row.until:0,timeoutReason:row&&row.until>this.clock()?row.reason:'',serverTime:this.clock(),broadcastRevision:this.broadcastRevision};}
  allowed(id){return !this.restricted(id)&&!this.isTimedOut(id);}
  save(){if(this.storageError)return false;if(!this.file)return true;try{mkdirSync(dirname(this.file),{recursive:true});const temp=this.file+'.'+process.pid+'.tmp';writeFileSync(temp,JSON.stringify({version:1,timeouts:[...this.timeouts.values()]}),{mode:0o600});renameSync(temp,this.file);return true;}catch{return false;}}
  limit(key,max=30,span=10000){const now=this.clock(),old=(this.rates.get(key)||[]).filter(at=>now-at<span);if(old.length>=max)return false;old.push(now);this.rates.set(key,old);return true;}
  connections(target='',sounds=false){const online=new Set(this.online().map(user=>user.id));return [...this.sessions.entries()].filter(([connection,s])=>(!target||s.id===target)&&online.has(s.id)&&s.consented&&s.visible&&(!sounds||s.soundEnabled)&&this.allowed(s.id));}
  sendTab(connection,packet){const state=this.sessions.get(connection);if(state)this.send(state.id,packet,connection);}
  publicBroadcast(){const b=this.broadcast;if(!b)return null;return {broadcastId:b.id,revision:this.broadcastRevision,ownerId:b.ownerId,hostTabId:this.sessions.get(b.host)?.tabId,kind:b.kind,title:b.title,startedAt:b.startedAt,serverTime:this.clock(),expires:b.expires,file:b.file||null};}
  list(token,id,includeCatalog=true){if(!this.moderator(token,id))return fail('Admin login required.',403);this.sweep();return {users:this.online().map(user=>({...user,...this.stateFor(user.id),ready:this.connections(user.id).length>0})),timeouts:[...this.timeouts.values()],broadcast:this.publicBroadcast(),broadcastRevision:this.broadcastRevision,sounds:includeCatalog?this.catalog:undefined,maxVideoBytes:this.videos.maxBytes,storageError:this.storageError};}
  action(token,id,data){
    const session=this.moderator(token,id);if(!session)return fail('Admin login required.',403);
    this.sweep();if(!this.limit('admin:'+token,90))return fail('Please slow down.',429);
    const action=String(data.action||''),targetId=String(data.targetId||'');
    if(action==='status')return this.list(token,id,data.catalog!==false);
    if(action==='timeout'||action==='clear_timeout'){
      if(!ID.test(targetId))return fail('Select a visitor.');
      const targetRole=this.role(targetId);if(targetId===id||targetRole==='owner'||targetRole==='admin'&&session.role!=='owner')return fail('You cannot time out this moderator.',403);
      if(this.storageError)return fail(this.storageError,503);
      const previous=this.timeouts.get(targetId);
      if(action==='timeout'){
        const duration=Number(data.durationMs),until=this.clock()+duration;
        if(!Number.isSafeInteger(duration)||duration<1000||!Number.isSafeInteger(until)||until>8640000000000000)return fail('Enter a valid timeout duration of at least one second.');
        const user=this.online().find(row=>row.id===targetId);
        this.timeouts.set(targetId,{id:targetId,name:text(user?.name||previous?.name||data.name||'Guest',24),reason:text(data.reason)||'Website access has been temporarily paused by an admin.',until});
      }else this.timeouts.delete(targetId);
      if(!this.save()){if(previous)this.timeouts.set(targetId,previous);else this.timeouts.delete(targetId);return fail('The timeout could not be saved.',503);}
      this.send(targetId,{type:'site_timeout',...this.stateFor(targetId)});
      if(action==='timeout'){this.onRestrict(targetId);this.removeViewer(targetId);this.stopSounds(targetId);if(this.broadcast?.ownerId===targetId)this.endBroadcast('The broadcaster’s access changed.');}
      return {access:this.stateFor(targetId)};
    }
    if(action==='play_sound'){
      const sound=this.catalog.find(row=>row.id===data.soundId);if(!sound)return fail('Choose a sound from the soundboard.');
      if(!this.limit('sounds:'+token,8,5000))return fail('Wait a moment before playing another sound.',429);
      const recipients=this.connections(targetId,true);if(!recipients.length)return fail('No selected visitors have accepted sound playback in an active tab.',409);
      const playbackId=randomUUID(),volume=Math.max(0,Math.min(1,Number.isFinite(Number(data.volume))?Number(data.volume):.65)),expires=this.clock()+30000;
      for(const [connection,state] of recipients){this.sounds.set(state.id,{playbackId,expires});this.sendTab(connection,{type:'site_sound',playbackId,soundId:sound.id,url:sound.url,fallbackUrl:sound.fallbackUrl||null,name:sound.name,volume,expires,from:session.role==='owner'?'Website owner':'Website admin'});}
      return {delivered:new Set(recipients.map(([,s])=>s.id)).size};
    }
    if(action==='stop_sound'){this.stopSounds(targetId);return {};}
    if(action==='broadcast_start'){
      if(this.broadcast)return fail('End the current video broadcast first.',409);
      const host=this.connections(id).find(([,s])=>s.tabId===data.tabId);if(!host)return fail('Keep this website visible and accept the terms before broadcasting.',409);
      const kind=data.kind;if(kind!=='live'&&kind!=='file')return fail('Choose gallery video or live camera.');
      let file=null,duration=2*60*60*1000;
      if(kind==='file'){
        const row=this.videos.get(data.video?.id,data.video?.key);if(!row||row.ownerId!==id)return fail('Upload a video from your gallery first.');
        const claimed=this.videos.claim({video:{id:row.id,key:row.key}},id);if(!claimed)return fail('The uploaded video could not be opened.');
        file={id:row.id,key:row.key,type:row.type,name:row.name};
        const seconds=Number(data.duration);if(Number.isFinite(seconds)&&seconds>0)duration=Math.min(duration,Math.ceil(seconds*1000)+15000);
      }
      const b={id:randomUUID(),ownerId:id,ownerToken:token,host:host[0],kind,file,title:text(data.title,100)||(kind==='live'?'Live video broadcast':'Video announcement'),startedAt:this.clock(),expires:this.clock()+duration,viewers:new Map()};this.broadcast=b;this.broadcastRevision++;
      for(const [connection] of this.connections())this.sendTab(connection,{type:'site_video_start',...this.publicBroadcast()});
      return {broadcast:this.publicBroadcast()};
    }
    const b=this.broadcast;
    if(action==='broadcast_stop'){
      if(!b)return {};if(b.ownerToken!==token&&session.role!=='owner')return fail('Only its broadcaster or an owner can end this video.',403);
      this.endBroadcast('Broadcast ended.');return {};
    }
    if(action==='live_signal'){
      if(!b||b.kind!=='live'||b.ownerId!==id||b.ownerToken!==token||b.id!==data.broadcastId)return fail('This live broadcast ended.',404);
      const viewer=b.viewers.get(String(data.viewerId||''));if(!viewer)return fail('That viewer left.',404);
      const signal=this.signal(data.signal,'host');if(!signal)return fail('Invalid broadcast signal.');
      this.sendTab(viewer,{type:'site_live_signal',broadcastId:b.id,from:id,signal});return {};
    }
    return fail('Unknown media action.');
  }
  visitor(id,connection,packet){
    const action=packet.action;
    if(action==='media_presence'){
      const previous=this.sessions.get(connection),state={id,tabId:text(packet.tabId,80),consented:packet.version===1&&packet.consented===true,visible:packet.visible===true,soundEnabled:packet.soundEnabled!==false};
      this.sessions.set(connection,state);this.sendTab(connection,{type:'site_media_state',tabId:state.tabId,...this.stateFor(id),broadcast:state.consented&&state.visible&&this.allowed(id)?this.publicBroadcast():null});
      if(!state.visible||!state.consented){this.removeViewer(id,connection);if(this.broadcast?.host===connection)this.endBroadcast('The broadcaster left the website.');}
      else if((!previous?.visible||!previous?.consented)&&this.broadcast)this.sendTab(connection,{type:'site_video_start',...this.publicBroadcast()});
      return true;
    }
    if(!['media_join','media_leave','media_signal'].includes(action))return false;
    const s=this.sessions.get(connection),b=this.broadcast;
    if(!s||!s.consented||!s.visible||!this.allowed(id)||!b||b.kind!=='live'||packet.broadcastId!==b.id)return true;
    if(action==='media_join'){
      if(connection===b.host)return true;
      const old=b.viewers.get(id);if(old===connection)return true;
      if(old)this.sendTab(old,{type:'site_video_end',broadcastId:b.id,reason:'Live video opened in another tab.'});
      b.viewers.set(id,connection);this.sendTab(b.host,{type:'site_live_join',broadcastId:b.id,viewerId:id});return true;
    }
    if(b.viewers.get(id)!==connection)return true;
    if(action==='media_leave'){this.removeViewer(id,connection);return true;}
    if(!this.limit('signal:'+b.id+':'+id,160))return true;
    const signal=this.signal(packet.signal,'viewer');if(signal)this.sendTab(b.host,{type:'site_live_signal',broadcastId:b.id,viewerId:id,signal});return true;
  }
  signal(value,side){
    if(!value||typeof value!=='object')return null;
    if(value.type===(side==='host'?'offer':'answer')&&typeof value.sdp==='string'&&value.sdp.startsWith('v=0')&&value.sdp.length<100000)return {type:value.type,sdp:value.sdp};
    const c=value.candidate;if(value.type==='candidate'&&c&&typeof c.candidate==='string'&&c.candidate.length<4096)return {type:'candidate',candidate:{candidate:c.candidate,sdpMid:typeof c.sdpMid==='string'?c.sdpMid.slice(0,100):null,sdpMLineIndex:Number.isInteger(c.sdpMLineIndex)?c.sdpMLineIndex:null}};
    return null;
  }
  removeViewer(id,connection){const b=this.broadcast;if(!b)return;const current=b.viewers.get(id);if(current&&(!connection||connection===current)){b.viewers.delete(id);this.sendTab(b.host,{type:'site_live_leave',broadcastId:b.id,viewerId:id});}}
  stopSounds(targetId=''){for(const id of [...this.sounds.keys()])if(!targetId||id===targetId){this.sounds.delete(id);this.send(id,{type:'site_sound_stop'});}}
  endBroadcast(reason){const b=this.broadcast;if(!b)return;this.broadcast=null;this.broadcastRevision++;for(const user of this.online())this.send(user.id,{type:'site_video_end',broadcastId:b.id,revision:this.broadcastRevision,reason});if(b.file)this.videos.remove(b.file.id,b.ownerId);}
  disconnect(id,connection){this.sessions.delete(connection);this.removeViewer(id,connection);if(this.broadcast?.host===connection)this.endBroadcast('The broadcaster disconnected.');}
  sweep(){
    const now=this.clock();let changed=false;
    for(const [id,row] of this.timeouts)if(row.until<=now){this.timeouts.delete(id);this.send(id,{type:'site_timeout',timeoutUntil:0,timeoutReason:''});changed=true;}
    if(changed)this.save();
    for(const [id,sound] of this.sounds)if(sound.expires<=now){this.sounds.delete(id);this.send(id,{type:'site_sound_stop'});}
    const b=this.broadcast;if(b&&(b.expires<=now||!this.moderator(b.ownerToken,b.ownerId)))this.endBroadcast('Broadcast ended.');
    for(const [key,times] of this.rates)if(!times.length||now-times[times.length-1]>60000)this.rates.delete(key);
  }
}
