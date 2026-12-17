CREATE TABLE matakuliah (
  kode TEXT PRIMARY KEY, nama TEXT NOT NULL, sks INT NOT NULL CHECK (sks > 0));
CREATE TABLE mahasiswa (
  nim TEXT PRIMARY KEY, nama TEXT NOT NULL, prodi TEXT,
  saldo_ukt NUMERIC NOT NULL DEFAULT 1000000 CHECK (saldo_ukt >= 0));
CREATE TABLE krs (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  nim TEXT NOT NULL REFERENCES mahasiswa(nim),
  kode_mk TEXT NOT NULL REFERENCES matakuliah(kode),
  semester TEXT NOT NULL DEFAULT '2026-1', nilai TEXT,
  UNIQUE (nim, kode_mk));