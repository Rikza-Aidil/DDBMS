const express = require('express');
const crypto = require('crypto');
const { Pool } = require('pg');
const fs = require('fs');

const N = Number(process.env.SHARD_COUNT || 3);        // jumlah shard
const shards = [5433, 5434, 5435].slice(0, N).map(port => {
  const p = new Pool({ host: 'localhost', port, user: 'postgres', password: 'secret',
    database: 'siakad', max: 20, connectionTimeoutMillis: 2000 });
  p.on('error', () => {});                             // shard mati tidak menjatuhkan server
  p.on('connect', c => c.on('error', () => {}));
  return p;
});

// Router: hash sharding pada NIM
const shardOf = nim =>
  parseInt(crypto.createHash('md5').update(String(nim)).digest('hex').slice(0, 8), 16) % N;

const fail = (msg, status = 400) => Object.assign(new Error(msg), { status });
const h = fn => (req, res) => fn(req, res).catch(e =>
  res.status(e.status || (e.code?.startsWith('23') ? 409 : 503)).json({ error: e.message || e.code }));
const all = sql => Promise.all(shards.map(db => db.query(sql)));   // kirim ke semua shard

const app = express();
app.use(express.json(), express.static('public'));

// ===== MODUL 1: HASH SHARDING =====
app.post('/mahasiswa', h(async (req, res) => {          // simpan ke SATU shard
  const { nim, nama, prodi } = req.body;
  const s = shardOf(nim);
  await shards[s].query('INSERT INTO mahasiswa(nim,nama,prodi) VALUES ($1,$2,$3)', [nim, nama, prodi]);
  res.status(201).json({ nim, shard: s + 1 });
}));

app.get('/mahasiswa/:nim', h(async (req, res) => {     // hanya ke SATU shard
  const s = shardOf(req.params.nim);
  const { rows } = await shards[s].query('SELECT * FROM mahasiswa WHERE nim=$1', [req.params.nim]);
  if (!rows[0]) throw fail('Mahasiswa tidak ditemukan', 404);
  res.json({ ...rows[0], shard: s + 1 });
}));

app.get('/stats', h(async (req, res) => {              // sebaran data per shard
  res.json((await all('SELECT COUNT(*)::int AS n FROM mahasiswa')).map((r, i) => ({ shard: i + 1, jumlah: r.rows[0].n })));
}));

// ===== MODUL 2: REPLIKASI TABEL REFERENSI =====
// Baca dari SATU replika acak
// Baca mata kuliah dengan FAILOVER: coba replika lain kalau satu mati
app.get('/matakuliah', h(async (req, res) => {
  const order = [...shards.keys()].sort(() => Math.random() - 0.5);
  for (const i of order) {
    try { return res.json((await shards[i].query('SELECT * FROM matakuliah ORDER BY kode')).rows); }
    catch (e) { /* coba replika berikutnya */ }
  }
  throw fail('Semua replika tidak tersedia', 503);
}));

// KRS disimpan di shard milik mahasiswanya
app.post('/krs', h(async (req, res) => {
  const s = shardOf(req.body.nim);
  const { rows } = await shards[s].query(
    'INSERT INTO krs(nim,kode_mk) VALUES ($1,$2) RETURNING *', [req.body.nim, req.body.kode_mk]);
  res.status(201).json({ ...rows[0], shard: s + 1 });
}));

// JOIN LOKAL: krs x matakuliah di satu shard saja
app.get('/krs/:nim', h(async (req, res) => {
  const { rows } = await shards[shardOf(req.params.nim)].query(
    'SELECT k.kode_mk, m.nama, m.sks FROM krs k JOIN matakuliah m ON m.kode=k.kode_mk WHERE k.nim=$1',
    [req.params.nim]);
  res.json({ nim: req.params.nim, total_sks: rows.reduce((a, r) => a + r.sks, 0), krs: rows });
}));

// ===== MODUL 3: QUERY TERDISTRIBUSI =====
// SCATTER-GATHER: kirim ke semua shard, gabungkan hasilnya
app.get('/mahasiswa', h(async (req, res) => {
  const rows = (await all('SELECT * FROM mahasiswa')).flatMap(r => r.rows);
  res.json(rows.sort((a, b) => a.nim.localeCompare(b.nim)));
}));

// AGREGASI LINTAS SHARD: map (SUM per shard) lalu reduce (jumlahkan di server)
app.get('/total-saldo', h(async (req, res) => {
  const per = (await all('SELECT COALESCE(SUM(saldo_ukt),0) AS s FROM mahasiswa'))
    .map(r => Number(r.rows[0].s));
  res.json({ total: per.reduce((a, b) => a + b, 0), per_shard: per });
}));

// ===== MODUL 4: TWO-PHASE COMMIT =====
const LOG = 'coordinator.log';
const active = new Set();                          // transaksi yang sedang berjalan
const sleep = ms => new Promise(r => setTimeout(r, Number(ms) || 0));
const posInt = v => { const n = Number(v); if (!Number.isInteger(n) || n <= 0) throw fail('Jumlah harus bilangan bulat positif'); return n; };

function logCommit(txid) {                         // keputusan COMMIT ditulis ke disk
  const fd = fs.openSync(LOG, 'a');
  fs.writeSync(fd, txid + '\n'); fs.fsyncSync(fd); fs.closeSync(fd);
}

async function twoPhase(parts) {                   // parts: [{ shard, run(client) }]
  const txid = 'tx-' + crypto.randomUUID();
  const prepared = [];
  active.add(txid);
  try {
    try {
      for (const { shard, run } of parts) {        // FASE 1: prepare (voting)
        const c = await shards[shard].connect();
        try {
          await c.query('BEGIN');
          await c.query("SET LOCAL lock_timeout = '3s'");
          await run(c);
          await c.query(`PREPARE TRANSACTION '${txid}_${shard}'`);
          prepared.push(shard);
        } catch (e) { await c.query('ROLLBACK').catch(() => {}); throw e; }
        finally { c.release(); }
      }
      await sleep(process.env.DELAY_PREPARE);      // simulasi crash SEBELUM keputusan
      logCommit(txid);                             // keputusan: COMMIT
    } catch (e) {                                  // ada yang NO: batalkan semua
      for (const s of prepared)
        await shards[s].query(`ROLLBACK PREPARED '${txid}_${s}'`).catch(() => {});
      throw e;
    }
    await sleep(process.env.DELAY_COMMIT);         // simulasi crash SESUDAH keputusan
    let pending = false;                           // FASE 2: commit
    for (const s of prepared)
      await shards[s].query(`COMMIT PREPARED '${txid}_${s}'`).catch(() => { pending = true; });
    return { txid, status: pending ? 'menunggu recovery' : 'committed' };
  } finally { active.delete(txid); }
}

// Recovery: ada di log = COMMIT, tidak ada = ROLLBACK
async function recover() {
  const done = new Set(fs.existsSync(LOG) ? fs.readFileSync(LOG, 'utf8').split('\n') : []);
  for (const db of shards) {
    try {
      const { rows } = await db.query("SELECT gid FROM pg_prepared_xacts WHERE database='siakad' AND gid LIKE 'tx-%'");
      for (const { gid } of rows) {
        const txid = gid.split('_')[0];
        if (active.has(txid)) continue;
        const aksi = done.has(txid) ? 'COMMIT' : 'ROLLBACK';
        await db.query(`${aksi} PREPARED '${gid}'`);
        console.log('recovery:', aksi, gid);
      }
    } catch (e) { /* shard mati, dicoba lagi 10 detik kemudian */ }
  }
}

// Tulis mata kuliah ke SEMUA shard secara atomik (2PC)
app.post('/matakuliah', h(async (req, res) => {
  const { kode, nama, sks } = req.body;
  res.status(201).json(await twoPhase(shards.map((_, shard) => ({ shard,
    run: c => c.query('INSERT INTO matakuliah VALUES ($1,$2,$3)', [kode, nama, sks]) }))));
}));

// Alihkan saldo UKT antar mahasiswa
app.post('/transfer-ukt', h(async (req, res) => {
  const from = String(req.body.from), to = String(req.body.to), amount = posInt(req.body.amount);
  if (from === to) throw fail('NIM asal dan tujuan sama');
  const move = (nim, delta) => async c => {
    const r = await c.query('UPDATE mahasiswa SET saldo_ukt = saldo_ukt + $1 WHERE nim = $2', [delta, nim]);
    if (!r.rowCount) throw fail(`NIM ${nim} tidak ditemukan`, 404);
  };
  const a = shardOf(from), b = shardOf(to);
  if (a !== b)                                     // beda shard: 2PC
    return res.json(await twoPhase([{ shard: a, run: move(from, -amount) }, { shard: b, run: move(to, amount) }]));
  const c = await shards[a].connect();             // sama shard: transaksi lokal biasa
  try {
    await c.query('BEGIN');
    await move(from, -amount)(c); await move(to, amount)(c);
    await c.query('COMMIT');
    res.json({ status: 'committed', shard: a + 1 });
  } catch (e) { await c.query('ROLLBACK').catch(() => {}); throw e; }
  finally { c.release(); }
}));

// >>> KODE MODUL BERIKUTNYA DITARUH DI ATAS BARIS INI <<<

// Jalankan recovery saat start dan tiap 10 detik (kecuali NO_RECOVERY diisi)
const pulihkan = !process.env.NO_RECOVERY;
(pulihkan ? recover() : Promise.resolve()).then(() => {
  if (pulihkan) setInterval(recover, 10000);
  app.listen(3000, () => console.log(`Server jalan di http://localhost:3000 (${N} shard) DELAY_COMMIT=${process.env.DELAY_COMMIT} NO_RECOVERY=${process.env.NO_RECOVERY}`));
});