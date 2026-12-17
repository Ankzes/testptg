import { readFileSync, mkdirSync, writeFileSync } from 'node:fs';
import { lookup } from 'node:dns/promises';
const dir = 'public-samples';
mkdirSync(dir, {recursive:true});
const endpoints = Object.fromEntries([...readFileSync('src/endpoints.rs','utf8').matchAll(/pub const (\w+): &str = "([^"]+)"/g)].map(m=>m.slice(1)));
const { CLOB, GAMMA, WS } = endpoints;
const docs='https://docs.polymarket.com';
const save=(name,data)=>writeFileSync(dir+'/'+name,Buffer.from(data).subarray(0,262144));
const log=(name,data)=>console.log('PROBE',name,JSON.stringify(data).slice(0,3000));
async function get(name,url,asJson=true) {
  const start=Date.now();
  try {
    const res=await fetch(url,{signal:AbortSignal.timeout(9000)});
    log(name,{status:res.status,ms:Date.now()-start});
    if(!res.ok)return;
    const raw=await res.text();
    save(name+(asJson?'.json':'.md'),raw);
    return asJson?JSON.parse(raw):raw;
  }catch(e){log(name,e.cause?.code||e.name)}
}
async function capture(url,sub,label) {
  return new Promise(resolve=>{
    const ws=new WebSocket(url);
    const seen=new Set();
    const trades={BUY:0,SELL:0,other:0,trade_id:0,tx:0,missing:0,seq:0};
    const timeout=setTimeout(()=>{ws.close();resolve()},16000);
    ws.onopen=()=>ws.send(JSON.stringify(sub));
    ws.onclose=()=>{clearTimeout(timeout);if(label==="ws")log("trade identity",trades);resolve()};
    ws.onerror=()=>log(label,'connection failed');
    ws.onmessage=({data})=>{
      try{
        const decoded=JSON.parse(data);
        for(const m of [decoded].flat()){
          const kind=m.event_type||m.topic;
          if(kind==="last_trade_price"){
            trades[["BUY","SELL"].includes(m.side)?m.side:"other"]++;
            if(m.seq!=null)trades.seq++;
            if(String(m.trade_id??"").trim())trades.trade_id++;
            else if(String(m.transaction_hash??"").trim())trades.tx++;
            else trades.missing++;
          }
          if(!['book' ,'price_change','last_trade_price','crypto_prices_chainlink'].includes(kind)||seen.has(kind))continue;
          seen.add(kind);
          save(label+'-'+kind+'.json',JSON.stringify(m));
          log(kind,{...m,bids:m.bids?.slice(-1),asks:m.asks?.slice(-1),price_changes:m.price_changes?.slice(0,2),payload:m.payload&&{...m.payload,data:m.payload.data?.slice(-1)}});
        }
      }catch{}
    };
  });
}
await Promise.all([CLOB,GAMMA,WS,docs].map(async url=>{
  const host=new URL(url).hostname;
  try {await lookup(host);log(host,'dns ok')}catch(e){log(host,e.code)}
}));
for(const k of ['version','time'])log(k,await get(k,CLOB+'/'+k));
const tasks=[capture('wss://ws-live-data.polymarket.com',{action:'subscribe',subscriptions:[{topic:'crypto_prices_chainlink',type:'*',filters:JSON.stringify({symbol:'btc/usd'})}]},'rtds')];
for(const page of ['nex','nex/market-feed-sequencing','trading/fees','api-reference/markets/get-clob-market-info']){
  tasks.push(get(page.split('/').pop(),docs+'/'+page+'.md',false).then(s=>{
    if(s&&page.endsWith("sequencing"))log("NEX rules",s.split("\n").filter(l=>/snapshot|cursor|book|seq|timestamp|resync|duplicate|gap|older/i.test(l)).slice(-45));
    if(s)log(page,s.split('\n').filter(l=>/delay|taker|itode|secondsDelay|\bsd\b|\bms\b|rounding|decimals|collateral|fee.*shares|epoch/i.test(l)).slice(0,25));
  }));
}
const ids=[];
for(const symbol of ['btc','eth'])for(const duration of [5,15]){
  const interval=duration*60,slug=symbol+'-updown-'+duration+'m-'+Math.floor(Date.now()/1000/interval)*interval;
  const name=symbol+duration;
  const g=(await get('gamma-'+name,GAMMA+'/markets?slug='+slug))?.[0];
  if(!g||!/^0x[0-9a-f]{62,64}$/i.test(g.conditionId))continue;
  if(name==='btc5'){
    const market=await get('market-'+name,CLOB+'/markets/'+g.conditionId);
    if(market)log('delay-fields',Object.fromEntries(Object.entries(market).filter(([k])=>/delay|taker|itode/.test(k))));
  }
  const c=await get('clob-'+name,CLOB+'/clob-markets/'+g.conditionId);
  log('gamma-'+name,Object.fromEntries(Object.entries(g).filter(([k])=>/delay|conditionId|slug|description|fee|outcomes|negRisk|endDate|clobTokenIds|order.*size|tick|itode/i.test(k))));
  log('clob-'+name,c??null);
  if(c?.t?.length===2)ids.push(...c.t.map(t=>t.t));
}
if(ids.length)tasks.push(capture(WS,{type:'market',assets_ids:ids,initial_dump:true},'ws'));
await Promise.all(tasks);
const index=await get('docs-index',docs+'/llms.txt',false);
const channel=index?.split("\n").find(l=>/market channel/i.test(l))?.match(/https:\/\/docs\.polymarket\.com\/[a-zA-Z0-9_/-]+\.md/)?.[0]??"https://docs.polymarket.com/market-data/websocket/market-channel.md";
if(channel){
  const schema=await get("market-channel",channel,false);
  const i=schema?.lastIndexOf('last_trade_price');
  if(i>=0)log("market trade schema",schema.slice(i,i+900));
}
const paths=[...new Set((index||'').match(/https:\/\/docs\.polymarket\.com\/[a-zA-Z0-9_/-]+\.md/g))].filter(u=>/delay|changelog|nex\/|rebates|sports|rtds/.test(u));
log('references',paths);
for(const u of paths.filter(u=>!u.includes('sequencing')).slice(0,14)){
  const s=await get(u.split('/').pop().slice(0,-3),u,false);
  if(s&&u.endsWith('/predictions.md')){
    const i=s.indexOf('Crypto Taker Delay Drops'); if(i>=0)log('schedule',s.slice(i,i+640));
  }
  if(s&&u.endsWith('/rtds-to-polybolt.md'))log('migration',s.slice(0,1700));
  if(s)log('details-'+u.split('/').pop(),s.split('\n').filter(l=>/\b(100|150|250|350|500)\s?(ms|milliseconds)|delay|precision|rounded|eligib|crypto_prices_chainlink/i.test(l)).slice(0,18));
}
