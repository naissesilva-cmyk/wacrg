import { createServer } from 'node:http';
import { inspect } from 'node:util';
import { BaileysSender } from './baileys-sender.js';
import { processNextMessage } from './outbox.js';
import { createWorkerDatabase } from './supabase-db.js';
import { decryptAuthSnapshot, deriveAuthEncryptionKey, encryptAuthSnapshot, restoreAuthDirectory, snapshotAuthDirectory } from './auth-snapshot.js';

installSensitiveLogGuard();
const config = loadConfig();
if (config.allowDirectSend) throw new Error('ALLOW_DIRECT_SEND must remain false; Nora only dispatches through the outbox.');
if (config.processor !== 'baileys') throw new Error('WHATSAPP_OUTBOX_PROCESSOR must be baileys for this worker.');
const db = createWorkerDatabase(config.supabaseUrl, config.workerToken);
const sender = new BaileysSender(
  config.authDir,
  async phoneE164 => {
    const affected=await db.registerOptOut(config.tenantId,phoneE164);
    if(affected===0)console.warn('[worker] opt-out recebido sem lead correspondente');
  },
  async message => {
    await db.registerInbound(config.tenantId,message);
    console.log('[worker] inbound WhatsApp registrado',{providerMessageId:message.providerMessageId});
  },
  async pairing => {
    await db.recordPairingState(config.tenantId,config.instanceId,pairing.state,pairing.qrCode??null,pairing.qrExpiresAt??null,pairing.lastError??null);
  }
);

let stopping=false;
let lastLeaseRenewalAt=0;
let lastAuthPersistAt=0;
let lastAuthChecksum:string|null=null;

const healthServer=createServer((request,response)=>{
  const leaseFresh=lastLeaseRenewalAt>0&&Date.now()-lastLeaseRenewalAt<config.leaseSeconds*1000;
  const connected=sender.isReady();
  const path=request.url?.split('?')[0]??'/';
  if(path!=='/healthz'&&path!=='/readyz'){
    response.writeHead(404,{'content-type':'application/json; charset=utf-8','cache-control':'no-store'});
    response.end(JSON.stringify({error:'not_found'}));
    return;
  }
  const ready=!stopping&&leaseFresh&&connected;
  const healthy=!stopping&&leaseFresh;
  const ok=path==='/readyz'?ready:healthy;
  response.writeHead(ok?200:503,{'content-type':'application/json; charset=utf-8','cache-control':'no-store'});
  response.end(JSON.stringify({status:ok?'ok':'not_ready',lease_fresh:leaseFresh,whatsapp_connected:connected,stopping}));
});
healthServer.listen(config.healthPort,'0.0.0.0',()=>console.log('[worker] health endpoint ativo',{port:config.healthPort}));

async function main():Promise<void>{
  await acquireInitialLease();
  if(stopping)return;
  await db.recordPairingState(config.tenantId,config.instanceId,'starting');

  try{
    const remote=await db.loadAuthSnapshot(config.tenantId);
    if(remote){
      const looksLikeUnsafeLegacySqlite=Boolean(remote.snapshot['session.db'])&&!remote.snapshot['.nora-auth-format'];
      if(looksLikeUnsafeLegacySqlite){
        console.warn('[worker] snapshot SQLite sem marcador de integridade; ignorando snapshot para evitar restaurar cópia inconsistente');
      }else{
        const decrypted=decryptAuthSnapshot(remote.snapshot,config.authEncryptionKey,config.tenantId);
        await restoreAuthDirectory(config.authDir,decrypted);
        lastAuthChecksum=remote.checksum;
        console.log('[worker] estado Baileys criptografado restaurado');
      }
    }

    const quarantined=await db.recoverStale(config.tenantId,config.staleAfterSeconds);
    if(quarantined>0)console.warn('[worker] stale dispatches quarantined',{count:quarantined});

    await sender.start();
    console.log('[worker] Nora WhatsApp outbox worker started');

    while(!stopping){
      try{
        await ensureLease();
        await persistAuthIfDue();

        const result=await processNextMessage(db,sender,{
          tenantId:config.tenantId,
          minIntervalSeconds:config.minIntervalSeconds,
          minContactIntervalSeconds:config.minContactIntervalSeconds,
          maxContactMessagesPerDay:config.maxContactMessagesPerDay,
          maxAttempts:config.maxAttempts,
          baseBackoffSeconds:config.baseBackoffSeconds
        });

        if(result!=='idle')console.log('[worker] dispatch result',result);
        await sleep(result==='idle'?config.pollIntervalMs:250);
      }catch(error){
        if(error instanceof Error&&error.message==='worker_lease_lost')throw error;
        console.error('[worker] iteration failed',error instanceof Error?error.message:'unknown_error');
        await sleep(config.errorBackoffMs);
      }
    }
  }finally{
    await sender.stop();
    await persistAuthSnapshot().catch(error=>console.error('[worker] auth snapshot final persist failed',error instanceof Error?error.message:'unknown_error'));
    await db.recordPairingState(config.tenantId,config.instanceId,'disconnected').catch(()=>undefined);
    await db.releaseLease(config.tenantId,config.instanceId).catch(error=>console.error('[worker] lease release failed',error instanceof Error?error.message:'unknown_error'));
  }
}

async function acquireInitialLease():Promise<void>{
  let attempts=0;
  while(!stopping){
    const acquired=await db.renewLease(config.tenantId,config.instanceId,config.leaseSeconds);
    if(acquired){
      lastLeaseRenewalAt=Date.now();
      if(attempts>0)console.log('[worker] lease adquirido após handoff',{attempts});
      return;
    }
    attempts++;
    if(attempts===1||attempts%6===0)console.warn('[worker] aguardando liberação do lease anterior',{attempts});
    await sleep(config.leaseAcquireRetryMs);
  }
  throw new Error('worker_stopping_before_lease');
}

async function persistAuthIfDue():Promise<void>{
  if(Date.now()-lastAuthPersistAt<config.authPersistIntervalMs)return;
  lastAuthPersistAt=Date.now();
  await persistAuthSnapshot();
}

async function persistAuthSnapshot():Promise<void>{
  if(!sender.isReady())return;
  const current=await snapshotAuthDirectory(config.authDir);
  if(!current||current.checksum===lastAuthChecksum)return;
  const encrypted=encryptAuthSnapshot(current.snapshot,config.authEncryptionKey,config.tenantId);
  await db.saveAuthSnapshot(config.tenantId,encrypted,current.checksum);
  lastAuthChecksum=current.checksum;
  console.log('[worker] estado Baileys criptografado persistido com sucesso');
}

async function ensureLease():Promise<void>{
  if(Date.now()-lastLeaseRenewalAt<config.leaseRenewIntervalMs)return;
  const renewed=await db.renewLease(config.tenantId,config.instanceId,config.leaseSeconds);
  if(!renewed)throw new Error('worker_lease_lost');
  lastLeaseRenewalAt=Date.now();
}

function shutdown(signal:string):void{
  if(stopping)return;
  stopping=true;
  console.log(`[worker] ${signal}; stopping`);
  healthServer.close();
}

process.on('SIGTERM',()=>shutdown('SIGTERM'));
process.on('SIGINT',()=>shutdown('SIGINT'));
void main().catch(async error=>{
  console.error('[worker] fatal startup error',error instanceof Error?error.message:'fatal_startup_error');
  await db.recordPairingState(config.tenantId,config.instanceId,'error',null,null,error instanceof Error?error.message:'fatal_startup_error').catch(()=>undefined);
  healthServer.close();
  process.exitCode=1;
});

function installSensitiveLogGuard():void{
  const sensitive=/(privKey|rootKey|ephemeralKeyPair|remoteIdentityKey|lastRemoteEphemeralKey|baseKey|chainKey|messageKeys|SessionEntry|_chains)/i;
  for(const level of ['log','info','warn','error','debug'] as const){
    const original=console[level].bind(console);
    console[level]=((...args:unknown[])=>{
      const rendered=args.map(value=>typeof value==='string'?value:inspect(value,{depth:4,breakLength:Infinity})).join(' ');
      if(sensitive.test(rendered)){
        original('[security] sensitive Baileys diagnostic suppressed');
        return;
      }
      original(...args);
    }) as typeof console[typeof level];
  }
}

function loadConfig(){
  const required=(name:string):string=>{
    const value=process.env[name]?.trim();
    if(!value)throw new Error(`Missing required environment variable ${name}`);
    return value;
  };
  const number=(name:string,fallback:number):number=>{
    const value=Number(process.env[name]??fallback);
    if(!Number.isFinite(value)||value<=0)throw new Error(`Invalid ${name}`);
    return value;
  };
  const integer=(name:string,fallback:number):number=>{
    const value=number(name,fallback);
    if(!Number.isInteger(value)||value>65535)throw new Error(`Invalid ${name}`);
    return value;
  };
  const uuid=(name:string):string=>{
    const value=required(name);
    if(!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(value))throw new Error(`Invalid ${name}`);
    return value;
  };
  const workerToken=required('WHATSAPP_WORKER_TOKEN');
  return {
    supabaseUrl:required('SUPABASE_URL'),
    workerToken,
    tenantId:uuid('WHATSAPP_TENANT_ID'),
    instanceId:process.env.WORKER_INSTANCE_ID?.trim()||`${process.env.HOSTNAME?.trim()||'nora-worker'}-${process.pid}`,
    authDir:process.env.BAILEYS_AUTH_DIR?.trim()||'/app/auth',
    authEncryptionKey:deriveAuthEncryptionKey(workerToken),
    processor:process.env.WHATSAPP_OUTBOX_PROCESSOR?.trim()||'baileys',
    allowDirectSend:process.env.ALLOW_DIRECT_SEND==='true',
    healthPort:integer('PORT',Number(process.env.HEALTH_PORT??8080)),
    minIntervalSeconds:number('MIN_INTERVAL_BETWEEN_SENDS',8),
    minContactIntervalSeconds:number('MIN_INTERVAL_BETWEEN_CONTACT_SENDS',1800),
    maxContactMessagesPerDay:number('MAX_CONTACT_MESSAGES_PER_DAY',3),
    pollIntervalMs:number('OUTBOX_POLL_INTERVAL_MS',2000),
    errorBackoffMs:number('WORKER_ERROR_BACKOFF_MS',5000),
    maxAttempts:number('OUTBOX_MAX_ATTEMPTS',5),
    baseBackoffSeconds:number('OUTBOX_BASE_BACKOFF_SECONDS',60),
    staleAfterSeconds:number('OUTBOX_STALE_AFTER_SECONDS',300),
    leaseSeconds:number('WORKER_LEASE_SECONDS',60),
    leaseRenewIntervalMs:number('WORKER_LEASE_RENEW_INTERVAL_MS',20000),
    leaseAcquireRetryMs:number('WORKER_LEASE_ACQUIRE_RETRY_MS',5000),
    authPersistIntervalMs:number('BAILEYS_AUTH_PERSIST_INTERVAL_MS',15000)
  };
}

const sleep=(ms:number)=>new Promise<void>(resolve=>setTimeout(resolve,ms));
