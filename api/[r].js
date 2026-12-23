const { Pool } = require('pg');
const C = require('crypto');
const { G } = require('../lib/seed');

const URL_ = process.env.DATABASE_URL || process.env.POSTGRES_URL;
let pool, ready;
const WHS = ['andijon', 'sergeli', 'besttools', 'berilgan'], SELL = WHS.slice(0, 3), ROLES = ['rahbar', 'sotuvchi', 'omborchi'];
class Err extends Error { constructor(code, msg) { super(msg); this.code_ = code; } }
const bad = m => { throw new Err(400, m); };
const str = (v, n) => String(v ?? '').trim().slice(0, n);
const int = (v, a, b, m) => { const n = Number(v); if (!Number.isInteger(n) || n < a || n > b) bad(m || 'Son noto‘g‘ri'); return n; };
const sha = s => C.createHash('sha256').update(s).digest('hex');
const scrypt = (p, salt) => new Promise((ok, no) => C.scrypt(p, salt, 32, { N: 16384, r: 8, p: 1 }, (e, k) => e ? no(e) : ok(k)));
const hash = async p => { const s = C.randomBytes(16).toString('hex'); return s + ':' + (await scrypt(p, s)).toString('hex'); };
const same = async (p, h) => { const [s, k] = h.split(':'); return C.timingSafeEqual(await scrypt(p, s), Buffer.from(k, 'hex')); };
const DUMMY = '00:' + '00'.repeat(32);
const passOk = p => { if (typeof p !== 'string' || p.length < 8 || p.length > 200) bad('Parol kamida 8 belgi bo‘lsin'); return p; };
const loginOk = l => { l = str(l, 40).toLowerCase(); if (!/^[a-z0-9._-]{3,40}$/.test(l)) bad('Login: kamida 3 ta lotin harfi yoki raqam'); return l; };

const DDL = `
create table if not exists users(id serial primary key, login text unique not null, name text not null, role text not null, wh text, pass text not null, active boolean not null default true);
create table if not exists sessions(tok text primary key, user_id int not null references users(id), exp timestamptz not null);
create table if not exists fails(k text not null, at timestamptz not null default now());
create index if not exists fails_k on fails(k, at);
create table if not exists products(id text primary key, n text not null, s text, t text not null, kw double precision, p int, ats int, ord int not null);
create table if not exists stock(wh text not null, pid text not null references products(id), qty int not null check (qty >= 0), primary key(wh, pid));
create table if not exists stock_meta(wh text primary key, at timestamptz not null, by_ text not null);
create table if not exists stock_log(id bigserial primary key, wh text not null, pid text not null, f int not null, t int not null, why text not null, by_ text not null, at timestamptz not null default now());
create table if not exists bookings(id bigserial primary key, key text unique not null, pid text not null references products(id), wh text not null, qty int not null check (qty > 0), client text not null, phone text not null, user_id int not null references users(id), at timestamptz not null default now(), exp timestamptz not null, st text not null default 'active');
create table if not exists sales(id bigserial primary key, key text unique not null, pid text not null references products(id), wh text not null, qty int not null check (qty > 0), client text not null, phone text not null, pay text not null, user_id int not null references users(id), at timestamptz not null default now(), st text not null default 'ok');
create table if not exists followups(id text not null, user_id int not null references users(id), data jsonb not null, at timestamptz not null default now(), primary key(user_id, id));
create table if not exists settings(k text primary key, v jsonb not null);`;

async function tx(fn) {
  const c = await pool.connect();
  try { await c.query('begin'); const r = await fn(c); await c.query('commit'); return r; }
  catch (e) { await c.query('rollback').catch(() => {}); throw e; }
  finally { c.release(); }
}
function init() {
  if (!URL_) throw new Err(503, 'Baza hali ulanmagan');
  if (!pool) { pool = new Pool({ connectionString: URL_, max: 4, idleTimeoutMillis: 10000, connectionTimeoutMillis: 10000 }); pool.on('error', e => console.error('pool', e.message)); }
  return ready ??= tx(async c => {
    await c.query('select pg_advisory_xact_lock(520052)');
    await c.query(DDL);
    if ((await c.query('select 1 from products limit 1')).rowCount) return;
    for (const [i, g] of G.entries()) await c.query('insert into products values($1,$2,$3,$4,$5,$6,$7,$8)', [g.id, g.n, g.s ?? null, g.t, g.kw ?? null, null, null, i]);
  }).catch(e => { ready = null; throw e; });
}

const lock = async (c, wh, pid) => {
  await c.query('insert into stock values($1,$2,0) on conflict do nothing', [wh, pid]);
  return (await c.query('select qty from stock where wh=$1 and pid=$2 for update', [wh, pid])).rows[0].qty;
};
const held = async (c, wh, pid, not) => (await c.query("select coalesce(sum(qty),0)::int n from bookings where wh=$1 and pid=$2 and st='active' and exp>now() and id<>$3", [wh, pid, not || 0])).rows[0].n;
const move = async (c, wh, pid, f, t, why, by) => {
  await c.query('update stock set qty=$3 where wh=$1 and pid=$2', [wh, pid, t]);
  await c.query('insert into stock_log(wh,pid,f,t,why,by_) values($1,$2,$3,$4,$5,$6)', [wh, pid, f, t, why, by]);
};
const item = async (c, b) => {
  const pid = str(b.pid, 20), wh = str(b.wh, 20);
  if (!SELL.includes(wh)) bad('Omborni tanlang');
  if (!(await c.query("select 1 from products where id=$1 and t<>'x'", [pid])).rowCount) bad('Modelni tanlang');
  const client = str(b.client, 80), phone = str(b.phone, 30), key = str(b.key, 60);
  if (!client && !phone) bad('Mijoz ismi yoki telefonini yozing');
  if (key.length < 8) bad('So‘rov noto‘g‘ri');
  return { pid, wh, client, phone, key, qty: int(b.qty, 1, 999, 'Sonini yozing') };
};
const session = async (id, res) => {
  const t = C.randomBytes(32).toString('base64url');
  await pool.query("insert into sessions values($1,$2,now()+interval '30 days')", [sha(t), id]);
  await pool.query('delete from sessions where exp<now()');
  res.setHeader('Set-Cookie', `__Host-el=${t}; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=2592000`);
};

const open = {
  async login(b, req, res) {
    const l = str(b.login, 40).toLowerCase(), ip = 'ip:' + str(String(req.headers['x-forwarded-for'] || '').split(',')[0], 60), lk = 'l:' + l;
    const q = await pool.query("select k,count(*)::int n from fails where k in($1,$2) and at>now()-interval '15 minutes' group by k", [ip, lk]);
    if (q.rows.some(r => r.n >= (r.k === ip ? 40 : 8))) throw new Err(429, 'Ko‘p marta xato kiritildi. 15 daqiqadan keyin urinib ko‘ring');
    const u = (await pool.query('select * from users where login=$1 and active', [l])).rows[0];
    const ok = await same(String(b.pass ?? '').slice(0, 200), u ? u.pass : DUMMY);
    if (!u || !ok) { await pool.query('insert into fails(k) values($1),($2)', [ip, lk]); throw new Err(401, 'Login yoki parol xato'); }
    await pool.query("delete from fails where k=$1 or at<now()-interval '1 day'", [lk]);
    await session(u.id, res); return {};
  },
  async setup(b, req, res) {
    const k = process.env.SETUP_KEY || '';
    if (k.length < 8) throw new Err(503, 'Vercelda SETUP_KEY yozilmagan (kamida 8 belgi)');
    const n = (await pool.query("select count(*)::int n from fails where k='setup' and at>now()-interval '15 minutes'")).rows[0].n;
    if (n >= 10) throw new Err(429, '15 daqiqadan keyin urinib ko‘ring');
    if (!C.timingSafeEqual(Buffer.from(sha(k)), Buffer.from(sha(String(b.key ?? ''))))) { await pool.query("insert into fails(k) values('setup')"); throw new Err(403, 'Maxsus kalit xato'); }
    const l = loginOk(b.login), name = str(b.name, 40) || bad('Ismingizni yozing'), p = await hash(passOk(b.pass));
    const id = await tx(async c => {
      await c.query('select pg_advisory_xact_lock(520053)');
      if ((await c.query('select 1 from users limit 1')).rowCount) throw new Err(409, 'Rahbar allaqachon yaratilgan');
      return (await c.query("insert into users(login,name,role,pass) values($1,$2,'rahbar',$3) returning id", [l, name, p])).rows[0].id;
    });
    await session(id, res); return {};
  }
};

const S = ['sotuvchi', 'rahbar'], O = ['omborchi', 'rahbar'], R = ['rahbar'];
const acts = {
  state: [ROLES, async (_, me) => {
    const boss = me.role === 'rahbar', price = me.role !== 'omborchi', q = (t, p) => pool.query(t, p).then(r => r.rows);
    const [pr, st, mt, lg, bk, sl, fu, us, lost, fm] = await Promise.all([
      q('select id,n,s,t,kw,p,ats from products order by ord'), q('select wh,pid,qty from stock'), q('select * from stock_meta'),
      q('select * from(select *,row_number() over(partition by wh order by id desc) k from stock_log) x where k<=12 order by id desc'),
      q("select b.*,u.name from bookings b join users u on u.id=b.user_id where st='active' and exp>now() order by exp"),
      price ? q(`select s.*,u.name from sales s join users u on u.id=s.user_id where s.at>now()-interval '30 days' and s.st='ok' ${boss ? '' : 'and s.user_id=$1'} order by s.id desc limit 500`, boss ? [] : [me.id]) : [],
      price ? q('select data from followups where user_id=$1 order by at desc limit 1000', [me.id]) : [],
      boss ? q('select id,login,name,role,wh,active from users order by id') : null,
      boss ? q("select data->>'why' why,count(*)::int n from followups where data->>'st'='lost' and at>now()-interval '30 days' group by 1 order by 2 desc") : null,
      price ? q("select v from settings where k='firm'") : []]);
    const stock = Object.fromEntries(WHS.map(w => { const m = mt.find(x => x.wh === w); return [w, { q: Object.fromEntries(st.filter(x => x.wh === w).map(x => [x.pid, x.qty])), at: m?.at, by: m?.by_, log: lg.filter(x => x.wh === w).map(x => ({ id: x.pid, from: x.f, to: x.t, at: x.at, by: x.by_, why: x.why })) }]; }));
    return { me: { id: me.id, name: me.name, role: me.role, wh: me.wh },
      products: price ? pr : pr.map(({ p, ats, ...x }) => x), stock,
      bookings: bk.map(b => { const own = boss || b.user_id === me.id; return { id: b.id, pid: b.pid, wh: b.wh, qty: b.qty, exp: b.exp, by: b.name, own, client: own ? b.client : '', phone: own ? b.phone : '' }; }),
      sales: sl.map(x => ({ id: x.id, pid: x.pid, wh: x.wh, qty: x.qty, client: x.client, phone: x.phone, pay: x.pay, at: x.at, by: x.name, undo: boss || Date.now() - x.at < 864e5 })),
      followups: fu.map(x => x.data), firm: fm[0]?.v ?? null, users: us, lost };
  }],
  stockset: [O, async (b, me) => {
    const wh = str(b.wh, 20); if (!WHS.includes(wh)) bad('Omborni tanlang');
    if (me.wh && me.wh !== wh) throw new Err(403, 'Bu ombor sizga biriktirilmagan');
    const ch = Array.isArray(b.changes) ? b.changes.slice(0, 200).map(x => ({ id: str(x.id, 20), f: int(x.from, 0, 99999), t: int(x.to, 0, 9999) })).sort((a, z) => a.id < z.id ? -1 : 1) : bad('So‘rov noto‘g‘ri');
    await tx(async c => {
      for (const x of ch) {
        if (!(await c.query('select 1 from products where id=$1', [x.id])).rowCount) bad('Model topilmadi');
        const cur = await lock(c, wh, x.id);
        if (cur !== x.f) throw new Err(409, 'Siz yozayotganda qoldiq o‘zgardi. Yangi sonni ko‘rib, qayta saqlang');
        if (cur !== x.t) await move(c, wh, x.id, cur, x.t, 'set', me.name);
      }
      await c.query('insert into stock_meta values($1,now(),$2) on conflict(wh) do update set at=now(),by_=$2', [wh, me.name]);
    }); return {};
  }],
  book: [S, async (b, me) => tx(async c => {
    const x = await item(c, b), q = await lock(c, x.wh, x.pid);
    if ((await c.query('select 1 from bookings where key=$1', [x.key])).rowCount) return {};
    const av = q - await held(c, x.wh, x.pid); if (x.qty > av) throw new Err(409, av > 0 ? `Bo‘sh turgani faqat ${av} ta` : 'Bu omborda bo‘sh generator yo‘q');
    await c.query("insert into bookings(key,pid,wh,qty,client,phone,user_id,exp) values($1,$2,$3,$4,$5,$6,$7,now()+interval '24 hours')", [x.key, x.pid, x.wh, x.qty, x.client, x.phone, me.id]); return {};
  })],
  unbook: [S, async (b, me) => {
    const r = await pool.query("update bookings set st='off' where id=$1 and st='active' and ($2 or user_id=$3)", [int(b.id, 1, 2 ** 53), me.role === 'rahbar', me.id]);
    if (!r.rowCount) throw new Err(404, 'Bron topilmadi'); return {};
  }],
  sell: [S, async (b, me) => tx(async c => {
    let bid = 0;
    if (b.bid) {
      const id = int(b.bid, 1, 2 ** 53), k = (await c.query('select pid,wh,qty,client,phone from bookings where id=$1 and ($2 or user_id=$3)', [id, me.role === 'rahbar', me.id])).rows[0];
      if (!k) throw new Err(404, 'Bron topilmadi'); bid = id; b = { ...b, ...k };
    }
    const x = await item(c, b), pay = b.pay === 'bank' ? 'bank' : 'cash', q = await lock(c, x.wh, x.pid);
    if ((await c.query('select 1 from sales where key=$1', [x.key])).rowCount) return {};
    if (bid) { const r = await c.query("update bookings set st='sold' where id=$1 and st='active'", [bid]); if (!r.rowCount) throw new Err(409, 'Bu bron allaqachon yopilgan'); }
    const av = q - await held(c, x.wh, x.pid, bid); if (x.qty > av) throw new Err(409, av > 0 ? `Bo‘sh turgani faqat ${av} ta` : 'Bu omborda bo‘sh generator yo‘q');
    await c.query('insert into sales(key,pid,wh,qty,client,phone,pay,user_id) values($1,$2,$3,$4,$5,$6,$7,$8)', [x.key, x.pid, x.wh, x.qty, x.client, x.phone, pay, me.id]);
    await move(c, x.wh, x.pid, q, q - x.qty, 'sale', me.name); return {};
  })],
  unsell: [S, async (b, me) => tx(async c => {
    const r = (await c.query(`update sales set st='off' where id=$1 and st='ok' and ($2 or (user_id=$3 and at>now()-interval '24 hours')) returning *`, [int(b.id, 1, 2 ** 53), me.role === 'rahbar', me.id])).rows[0];
    if (!r) throw new Err(404, 'Sotuv topilmadi yoki 24 soat o‘tgan. Rahbarga ayting');
    const q = await lock(c, r.wh, r.pid); await move(c, r.wh, r.pid, q, q + r.qty, 'undo', me.name); return {};
  })],
  followup: [S, async (b, me) => {
    const d = b.rec; if (!d || typeof d !== 'object' || !/^[a-z0-9-]{3,40}$/.test(d.id) || !Array.isArray(d.w) || JSON.stringify(d).length > 8000) bad('So‘rov noto‘g‘ri');
    await pool.query('insert into followups(id,user_id,data) values($1,$2,$3) on conflict(user_id,id) do update set data=$3,at=now()', [d.id, me.id, d]); return {};
  }],
  passwd: [ROLES, async (b, me, res) => {
    const u = (await pool.query('select pass from users where id=$1', [me.id])).rows[0];
    if (!await same(String(b.old ?? '').slice(0, 200), u.pass)) throw new Err(403, 'Eski parol xato');
    await pool.query('update users set pass=$1 where id=$2', [await hash(passOk(b.pass)), me.id]);
    await pool.query('delete from sessions where user_id=$1', [me.id]); await session(me.id, res); return {};
  }],
  logout: [ROLES, async (_, me, res) => { await pool.query('delete from sessions where tok=$1', [me.tok]); res.setHeader('Set-Cookie', '__Host-el=; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=0'); return {}; }],
  useradd: [R, async b => {
    const l = loginOk(b.login), name = str(b.name, 40) || bad('Ismini yozing'), role = ROLES.includes(b.role) ? b.role : bad('Rolni tanlang'), wh = role === 'omborchi' && WHS.includes(b.wh) ? b.wh : null;
    try { await pool.query('insert into users(login,name,role,wh,pass) values($1,$2,$3,$4,$5)', [l, name, role, wh, await hash(passOk(b.pass))]); }
    catch (e) { if (e.code === '23505') throw new Err(409, 'Bu login band'); throw e; } return {};
  }],
  userset: [R, async (b, me) => {
    const id = int(b.id, 1, 2 ** 31 - 1);
    if (typeof b.active === 'boolean') { if (id === me.id) bad('O‘zingizni o‘chira olmaysiz'); await pool.query('update users set active=$1 where id=$2', [b.active, id]); }
    else await pool.query('update users set pass=$1 where id=$2', [await hash(passOk(b.pass)), id]);
    if (id !== me.id) await pool.query('delete from sessions where user_id=$1', [id]); return {};
  }],
  firm: [R, async b => {
    const v = { head: str(b.head, 120), info: str(b.info, 600), sign: str(b.sign, 120), dir: str(b.dir, 80), tel: str(b.tel, 60) };
    if (Object.values(v).some(x => !x)) bad('Hamma rekvizitni to‘ldiring');
    await pool.query("insert into settings values('firm',$1) on conflict(k) do update set v=$1", [v]); return {};
  }],
  load: [R, async (b, me) => {
    let d; try { d = JSON.parse(String(b.text).slice(0, 20000)); } catch { bad('Matn to‘liq nusxalanmagan'); }
    const obj = x => x && typeof x === 'object' ? Object.entries(x) : [];
    await tx(async c => {
      for (const [id, [p, a]] of obj(d.prices)) await c.query('update products set p=$2,ats=$3 where id=$1', [id, int(p, 1, 1e7), a ? int(a, 1, 1e7) : null]);
      for (const [wh, m] of obj(d.stock)) {
        if (!WHS.includes(wh)) bad('Ombor topilmadi');
        for (const [id, q] of obj(m)) { const cur = await lock(c, wh, id), n = int(q, 0, 9999); if (cur !== n) await move(c, wh, id, cur, n, 'set', me.name); }
        await c.query('insert into stock_meta values($1,$2,$3) on conflict(wh) do update set at=$2,by_=$3', [wh, new Date(d.at || Date.now()), 'Jadvaldan']);
      }
      if (d.firm) await c.query("insert into settings values('firm',$1) on conflict(k) do update set v=$1", [Object.fromEntries(['head', 'info', 'sign', 'dir', 'tel'].map(k => [k, str(d.firm[k], 600)]))]);
    }); return {};
  }],
  prices: [R, async b => {
    if (!Array.isArray(b.items) || b.items.length > 100) bad('So‘rov noto‘g‘ri');
    const v = x => x === '' || x == null ? null : int(x, 1, 10000000, 'Narx noto‘g‘ri');
    await tx(async c => { for (const x of b.items) await c.query('update products set p=$2,ats=case when ats is null then null else coalesce($3,ats) end where id=$1', [str(x.id, 20), v(x.p), v(x.ats)]); }); return {};
  }]
};

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const send = (c, o) => { res.statusCode = c; res.setHeader('Content-Type', 'application/json; charset=utf-8'); res.end(JSON.stringify(o)); };
  try {
    const r = req.query.r;
    if (req.method !== 'POST' || req.headers['x-elegan'] !== '1') return send(405, { error: 'Ruxsat yo‘q' });
    await init();
    const b = req.body && typeof req.body === 'object' ? req.body : {};
    if (Object.hasOwn(open, r)) return send(200, await open[r](b, req, res));
    if (!Object.hasOwn(acts, r)) return send(404, { error: 'Topilmadi' });
    const t = /(?:^|;\s*)__Host-el=([\w-]+)/.exec(req.headers.cookie || '')?.[1];
    const me = t && (await pool.query('select u.id,u.name,u.role,u.wh,s.tok from sessions s join users u on u.id=s.user_id where s.tok=$1 and s.exp>now() and u.active', [sha(t)])).rows[0];
    if (!me) { const n = (await pool.query('select 1 from users limit 1')).rowCount; return send(401, { error: 'Qayta kiring', setup: !n }); }
    if (!acts[r][0].includes(me.role)) throw new Err(403, 'Sizda bu ish uchun ruxsat yo‘q');
    return send(200, await acts[r][1](b, me, res));
  } catch (e) {
    if (e instanceof Err) return send(e.code_, { error: e.message });
    console.error(e); return send(500, { error: 'Serverda xato. Birozdan keyin qayta urinib ko‘ring' });
  }
};
