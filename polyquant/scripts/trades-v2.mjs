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
const sample=await query(base+'?limit=2&taker_only=true');
const rows=Array.isArray(sample)?sample:sample.data??sample.trades;
console.log('V2 response',JSON.stringify({envelope:Object.keys(sample),fields:Object.keys(rows?.[0]??{}),count:rows?.length}));
