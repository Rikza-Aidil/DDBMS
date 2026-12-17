(async () => {
  for (const [kode, nama, sks] of [['IF101','Basis Data',3],['IF102','Algoritma',3],
    ['IF103','Jaringan Komputer',3],['IF104','Sistem Terdistribusi',3],['IF105','Pemrograman Web',2]]) {
    const r = await fetch('http://localhost:3000/matakuliah', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ kode, nama, sks }) });
    if (!r.ok) console.log(kode, await r.text());
  }
  console.log('seed matakuliah selesai');
})();