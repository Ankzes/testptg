// Public research probe. Never feed on-chain timestamps into execution.
const base = 'https://data-api.polymarket.com/v2/trades';
async function query(url) {
  const r = await fetch(url,{signal:AbortSignal.timeout(12000)});
  if (!r.ok) throw new Error(`HTTP ${r.status}: ${(await r.text()).slice(0,200)}`);
  return r.json();
}
const schema=await fetch('https://docs.polymarket.com/api-reference/feeds/list-trades.md',{signal:AbortSignal.timeout(12000)});
const lines=(await schema.text()).split('\n');
console.log('V2 schema',schema.status,JSON.stringify(lines.filter(x=>/name:|cursor|taker.only|timestamp|transaction.hash|paginat|condition.id/i.test(x)).slice(0,65)).slice(0,3500));
for(const field of ["start","end","taker_only","limit"]){
  const at=lines.findIndex(l=>l.trim()==="- name: "+field);
  if(at>=0)console.log("parameter",field,lines.slice(at,at+10).map(l=>l.trim()).join(" "));
}
const historical='0x01654099c26c3c0c4efaf40ccf322cb71c000000000000000000000000000000';
const firstPrint={market:historical,asset_id:'631210259239027576083755750570531892302705366524566925939477472499019546625',side:'BUY',price:'0.56',size:'9.99',timestamp:'1797490968033'};
const decimal=v=>String(v).replace(/(\.\d*?)0+$/,'$1').replace(/\.$/,'');
async function investigate(label,print,taker) {
  // A finite block-time search window for diagnostics only, no execution clock.
  const sec=Math.floor(Number(print.timestamp)/1000);
  // start and end apply only to user queries. Filter condition pages locally.
  const q=new URLSearchParams({condition:print.market,taker_only:String(taker),limit:'500'});
  let outside=0,rows=0,pages=0,hashes=0,candidates=0,more=false;
  const tx=new Set(),cursors=new Set(),lags=[];
  do {
    const {data,pagination}=await query(base+'?'+q);
    if(data===null && !pagination?.next_cursor)break;
    if(!Array.isArray(data)||!pagination)throw Error('unexpected V2 envelope');
    pages++;
    for(const t of data){
      if(t.condition_id!==print.market || !Number.isSafeInteger(t.timestamp))throw Error('filter mismatch '+JSON.stringify({label,condition:t.condition_id===print.market,timestamp:t.timestamp,sec}));
      if(t.timestamp<sec-10||t.timestamp>sec+30){outside++;continue;}
      rows++;
      if(/^0x[0-9a-f]{64}$/i.test(t.transaction_hash)){
        hashes++;
        tx.add(t.transaction_hash);
      }
      if(t.token_id===print.asset_id&&t.side===print.side&&decimal(t.price)===decimal(print.price)&&decimal(t.size)===decimal(print.size)){
        candidates++;
        lags.push(t.timestamp-sec);
      }
    }
    const cursor=pagination.next_cursor;
    more=!!cursor;
    if(!more)break;
    if(cursors.has(cursor))throw Error('repeated cursor');
    cursors.add(cursor);
    q.delete('limit');
    q.set('cursor',cursor);
  }while(pages<5);
  console.log('V2 comparison',JSON.stringify({label,taker,pages,outside,rows,hashes,distinct_transactions:tx.size,more,candidates,block_seconds_minus_ws_floor:lags.slice(0,5)}));
}
for(const taker of [true,false])await investigate('CI-49997066631',firstPrint,taker);
const {existsSync,readFileSync}=await import('node:fs');
const path='public-samples/ws-last_trade_price.json';
if(existsSync(path))await investigate('recent',JSON.parse(readFileSync(path)),true);
