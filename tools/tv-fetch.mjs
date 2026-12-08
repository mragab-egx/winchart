// EGX daily/weekly bars from the TradingView websocket feed.
// Dependency-free (raw TLS + RFC6455), Node only: it cannot run in the browser,
// so the app's page is untouched and the data files keep their existing shape:
//   {"symbol":"ABUK.CA","fetched_at":"...","series":{"1d":[[t,o,h,l,c,v],...],"1wk":[...]}}
// Attribution: bars are sourced from TradingView (https://www.tradingview.com/).
import tls from 'node:tls';
import crypto from 'node:crypto';
import fs from 'node:fs';

function wsConnect(host, path){
  return new Promise((resolve, reject) => {
    const sock = tls.connect({ host, port: 443, servername: host }, () => {
      const key = crypto.randomBytes(16).toString('base64');
      sock.write(
        `GET ${path} HTTP/1.1\r\n` +
        `Host: ${host}\r\n` +
        `Upgrade: websocket\r\n` +
        `Connection: Upgrade\r\n` +
        `Sec-WebSocket-Key: ${key}\r\n` +
        `Sec-WebSocket-Version: 13\r\n` +
        `Origin: https://www.tradingview.com\r\n` +
        `User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36\r\n` +
        `\r\n`);
    });
    let buf = Buffer.alloc(0);
    let upgraded = false;
    const handlers = [];
    const api = {
      send(text){
        const payload = Buffer.from(text, 'utf8');
        const len = payload.length;
        let header;
        const mask = crypto.randomBytes(4);
        if (len < 126){ header = Buffer.alloc(2); header[1] = 0x80 | len; }
        else if (len < 65536){ header = Buffer.alloc(4); header[1] = 0x80 | 126; header.writeUInt16BE(len, 2); }
        else { header = Buffer.alloc(10); header[1] = 0x80 | 127; header.writeBigUInt64BE(BigInt(len), 2); }
        header[0] = 0x81;
        for (let i = 0; i < len; i++) payload[i] ^= mask[i & 3];
        sock.write(Buffer.concat([header, mask, payload]));
      },
      onMessage(fn){ handlers.push(fn); },
      close(){ try { sock.destroy(); } catch {} },
    };
    function parseFrames(){
      while (buf.length >= 2){
        const b0 = buf[0], b1 = buf[1];
        const opcode = b0 & 0x0f;
        const masked = (b1 & 0x80) !== 0;
        let len = b1 & 0x7f, off = 2;
        if (len === 126){ if (buf.length < 4) return; len = buf.readUInt16BE(2); off = 4; }
        else if (len === 127){ if (buf.length < 10) return; len = Number(buf.readBigUInt64BE(2)); off = 10; }
        if (masked) off += 4;
        if (buf.length < off + len) return;
        const payload = buf.slice(off, off + len);
        buf = buf.slice(off + len);
        if (opcode === 1 || opcode === 2){
          for (const h of handlers) h(payload.toString('utf8'));
        } else if (opcode === 9){
          const p = payload;
          const header = Buffer.from([0x8a, 0x80 | p.length]);
          const mask = crypto.randomBytes(4);
          const q = Buffer.from(p); for (let i = 0; i < q.length; i++) q[i] ^= mask[i & 3];
          sock.write(Buffer.concat([header, mask, q]));
        } else if (opcode === 8){ sock.destroy(); return; }
      }
    }
    sock.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      if (!upgraded){
        const idx = buf.indexOf('\r\n\r\n');
        if (idx === -1) return;
        const head = buf.slice(0, idx).toString();
        if (!/^HTTP\/1\.1 101/.test(head)){ reject(new Error('handshake failed: ' + head.split('\r\n')[0])); sock.destroy(); return; }
        upgraded = true;
        buf = buf.slice(idx + 4);
        resolve(api);
      }
      if (upgraded) parseFrames();
    });
    sock.on('error', (e) => reject(e));
    setTimeout(() => { if (!upgraded) reject(new Error('handshake timeout')); }, 15000);
  });
}

function parseTvFrames(buf){
  const out = []; let i = 0;
  while (i < buf.length){
    if (buf.startsWith('~m~', i)){
      const j = buf.indexOf('~m~', i + 3);
      if (j === -1) break;
      const len = parseInt(buf.slice(i + 3, j), 10);
      out.push(buf.slice(j + 3, j + 3 + len));
      i = j + 3 + len;
    } else if (buf.startsWith('~h~', i)){
      const j = buf.indexOf('~h~', i + 3);
      i = (j === -1) ? buf.length : j + 3;
    } else i++;
  }
  return out;
}

async function getBars(symbol, tf, n){
  const host = 'data.tradingview.com';
  const path = '/socket.io/websocket?from=chart%2F&type=chart';
  const ws = await wsConnect(host, path);
  const wrap = (m) => { const s = JSON.stringify(m); return '~m~' + Buffer.byteLength(s) + '~m~' + s; };
  const cs = 'cs_' + Math.random().toString(36).slice(2, 10);
  const sds = 'sds_sym_1';
  return await new Promise((resolve, reject) => {
    const timer = setTimeout(() => { ws.close(); reject(new Error('timeout waiting bars for ' + symbol)); }, 20000);
    ws.onMessage((raw) => {
      for (const f of parseTvFrames(raw)){
        let j; try { j = JSON.parse(f); } catch { continue; }
        if (j.m === 'symbol_error' || j.m === 'series_error' || j.m === 'critical_error'){
          clearTimeout(timer); ws.close();
          reject(new Error(j.m + ' ' + JSON.stringify(j.p).slice(0, 160))); return;
        }
        if (j.m === 'timescale_update'){
          const du2 = j.p[1] || {}; const s1 = du2.s1 || du2.sds_1;
          if (s1 && s1.s){
            const bars = s1.s.map(b => ({ t: b.v[0], o: b.v[1], h: b.v[2], l: b.v[3], c: b.v[4], v: b.v[5] }));
            clearTimeout(timer); ws.close(); resolve(bars); return;
          }
        }
      }
    });
    ws.send(wrap({ m: 'set_auth_token', p: ['unauthorized_user_token'] }));
    ws.send(wrap({ m: 'chart_create_session', p: [cs, ''] }));
    ws.send(wrap({ m: 'resolve_symbol', p: [cs, sds, '={"adjustment":"splits","symbol":"' + symbol + '"}'] }));
    ws.send(wrap({ m: 'create_series', p: [cs, 'sds_1', 's1', sds, tf, n, ''] }));
  });
}

// ---- EGX fetch + write --------------------------------------------------
const EGX = ["ABUK","COMI","SKPC","EGAL","ARCC","ISPH","MBSC","CLHO","ORHD","MASR","AALR","AMOC",
             "SWDY","ETEL","HRHO","TMGH","EAST","MFPC","PHDC","ESRS","SUGR","JUFO","ORAS","CCAP",
             "ELSH","SPMD","PHAR","OCDI","ALCN","BCOM","EKHO","ETRS"];
const DAILY_N = 400, WEEKLY_N = 400, KEEP_DAILY = 260, KEEP_WEEKLY = 160;
const OUT = 'data';

const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const r4 = (x) => (x == null ? null : Math.round(x * 10000) / 10000);
const ymd = (d) => d.toISOString().slice(0, 10);
const barDate = (t) => ymd(new Date(t * 1000));

function cairoNow(){
  const parts = new Intl.DateTimeFormat('en-CA', { timeZone: 'Africa/Cairo', year: 'numeric',
    month: '2-digit', day: '2-digit', hour: '2-digit', hour12: false }).formatToParts(new Date());
  const g = (k) => Number(parts.find(p => p.type === k).value);
  return { y: g('year'), m: g('month'), d: g('day'), h: g('hour') % 24 };
}

function expectedSession(){
  const c = cairoNow();
  let d = new Date(Date.UTC(c.y, c.m - 1, c.d));
  if (c.h < 15) d = new Date(d.getTime() - 86400000);
  for (;;){
    const wd = d.getUTCDay();               // 0 Sun ... 5 Fri, 6 Sat
    if (wd === 5 || wd === 6){ d = new Date(d.getTime() - 86400000); continue; }
    return ymd(d);
  }
}

function clean(bars, keep){
  const seen = new Set(); const out = [];
  for (const b of bars.slice().sort((a, b) => a.t - b.t)){
    const t = Math.floor(b.t);
    if (!t || b.c == null || seen.has(t)) continue;
    seen.add(t);
    out.push([t, r4(b.o), r4(b.h), r4(b.l), r4(b.c), Math.round(b.v || 0)]);
  }
  return out.slice(-keep);
}

async function one(base){
  const sym = 'EGX:' + base;
  const daily = clean(await getBars(sym, '1D', DAILY_N), KEEP_DAILY);
  await sleep(120);
  const weekly = clean(await getBars(sym, 'W', WEEKLY_N), KEEP_WEEKLY);
  if (!daily.length) throw new Error('no daily bars');
  return { daily, weekly };
}

function storedLast(base){
  try {
    const bars = (JSON.parse(fs.readFileSync(OUT + '/' + base + '.CA.json', 'utf8')).series || {}).x1d || null;
    const s = (JSON.parse(fs.readFileSync(OUT + '/' + base + '.CA.json', 'utf8')).series || {}).d1 || null;
    return null;
  } catch { return null; }
}

function readLast(base){
  try {
    const doc = JSON.parse(fs.readFileSync(OUT + '/' + base + '.CA.json', 'utf8'));
    const bars = (doc.series || {})['1d'] || [];
    return bars.length ? barDate(bars[bars.length - 1][0]) : null;
  } catch { return null; }
}

async function main(){
  fs.mkdirSync(OUT, { recursive: true });
  const exp = expectedSession();
  const failed = [], done = new Set();

  async function attempt(base){
    try {
      const { daily, weekly } = await one(base);
      const doc = { symbol: base + '.CA', fetched_at: new Date().toISOString().replace(/\.\d+Z$/, 'Z'),
                    series: { '1d': daily } };
      if (weekly.length) doc.series['1wk'] = weekly;
      fs.writeFileSync(OUT + '/' + base + '.CA.json', JSON.stringify(doc));
      done.add(base);
      console.log('ok', base, barDate(daily[daily.length - 1][0]), 'n1d=' + daily.length, 'n1wk=' + weekly.length);
    } catch (e){
      console.log('fail', base, e.message);
      failed.push(base);
    }
  }

  for (const base of EGX){ await attempt(base); await sleep(150); }

  for (let pass = 1; pass <= 3; pass++){
    const lag = EGX.filter(b => done.has(b) && (readLast(b) || '') < exp);
    if (!lag.length) break;
    console.log('behind after pass', pass, 'expected', exp, lag.join(','));
    await sleep(60000);
    for (const base of lag){ await attempt(base); await sleep(150); }
  }

  const stale = EGX.filter(b => done.has(b) && (readLast(b) || '') < exp);
  const never = EGX.filter(b => !done.has(b));
  console.log('expected session', exp, 'stale', JSON.stringify(stale), 'failed', JSON.stringify(never));
  if (stale.length) console.log('::warning::EGX symbols still on an older session than ' + exp + ': ' + stale.join(','));
  if (never.length) console.log('::warning::EGX symbols with no bars from the feed: ' + never.join(','));
}

main().catch(e => { console.error('fatal', e && e.message); process.exit(1); });
