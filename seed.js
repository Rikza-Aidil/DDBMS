const depan = ['Ahmad','Siti','Budi','Dewi','Rizky','Nur','Fajar','Putri','Dimas','Ayu'];
const belakang = ['Pratama','Lestari','Santoso','Wulandari','Hidayat','Kusuma','Saputra','Rahmawati','Nugroho','Permata'];

(async () => {
  for (let i = 0; i < 100; i++) {
    if (process.env.GENAP && i % 2 === 0) continue;    // hanya NIM genap (eksperimen hotspot)
    const r = await fetch('http://localhost:3000/mahasiswa', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ nim: String(2024001 + i),
        nama: `${depan[i % 10]} ${belakang[Math.floor(i / 10)]}`, prodi: 'Teknik Informatika' })
    });
    if (!r.ok) console.log(i, await r.text());
  }
  console.log('seed selesai');
})();