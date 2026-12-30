# Web Dummy HD430S

`webdumy.py` adalah aplikasi web satu file untuk mengendalikan dan memantau node **HD430S dummy** lewat MQTT. Semua perintah dikirim melalui broker MQTT; laptop tidak membuka sambungan langsung ke ESP32, sehingga bisa dipakai dari jaringan mana pun yang punya internet.

## Kebutuhan

- Python 3
- Browser modern
- Pustaka `paho-mqtt>=2.0,<3` (dipasang otomatis saat pertama kali dijalankan)
- Akses ke broker MQTT yang sama dengan ESP (`mqtt.dpuair.jatimprov.info`, port 8883/TLS)

## Cara Menjalankan

**Windows:** klik dua kali file `webdumy.py`, atau dari terminal:

```bash
python webdumy.py
```

**Linux / macOS:**

```bash
python3 webdumy.py
```

Saat pertama kali jalan, skrip akan memasang `paho-mqtt` bila belum ada. Setelah tersambung ke broker, browser otomatis membuka:

```
http://localhost:8080
```

Biarkan jendela terminal tetap terbuka. Tutup jendela tersebut (atau tekan `Ctrl+C`) untuk menghentikan aplikasi.

Jika muncul peringatan port tidak bisa dipakai, kemungkinan aplikasi ini sudah berjalan di jendela lain. Tutup jendela lama atau ganti `web_port` di bagian konfigurasi.

## Konfigurasi

Ubah blok `CONF` di bagian atas `webdumy.py`:

```python
CONF = {
    "host": "mqtt.dpuair.jatimprov.info",
    "port": 8883,
    "user": "USER_BROKER",
    "pass": "PASSWORD_BROKER",
    "ctrl_base": "firos/jember/dummy",
    "web_port": 8080,
}
```

| Kunci | Keterangan |
|---|---|
| `host` | Alamat broker MQTT |
| `port` | Port broker (8883 untuk MQTT over TLS) |
| `user`, `pass` | Kredensial akun broker. Jangan commit kredensial asli ke repositori publik. |
| `ctrl_base` | Prefix topic kontrol. **Harus sama** dengan `CTRL_BASE` di `espdumy/espdumy.ino`. |
| `web_port` | Port web lokal (default `8080`) |

Sertifikat CA broker (ISRG Root X1) sudah disematkan di dalam file, jadi tidak perlu file sertifikat terpisah.

## Cara Pakai

1. Buka `http://localhost:8080`.
2. Tunggu status **Broker** dan **ESP** berubah menjadi tersambung/online. ESP melapor setiap 15 detik, jadi node bisa muncul hingga ±15 detik setelah ESP menyala.
3. Klik **Tambah node** untuk membuat node baru pada ESP yang terdeteksi. Anda bisa menyalin nilai awal dari node yang sudah ada.
4. Pada node terpilih, atur:
   - **Nama node**, **Topic data**, **Interval kirim (ms)**, **Periode sinus (detik)**.
   - **Kirim data**, **Retain**, dan **Simulasi Modbus putus**.
   - **Nilai dummy** untuk `empty_height`, `water_level`, `flow_velocity`, `instant_flow`, `cumulative_flow`, `flow_signal`, dan `level_signal`. Setiap item punya pilihan pola: Tetap, Acak, Sinus, atau Naik terus, plus nilai dasar, perubahan (boleh negatif), dan opsi **Gagal baca** (mengirim `null`).
   - **Relay simulasi**: mode Manual/Otomatis, parameter, kondisi ON, threshold, hysteresis, dan perilaku saat data error.
5. Perubahan yang belum dikirim ditandai kuning. Klik **Kirim ke ESP** untuk menyimpan, atau **Batalkan** untuk mengembalikan nilai terakhir dari ESP.
6. Tombol **Relay ON / OFF** langsung mengirim perintah dan memindahkan relay ke mode Manual.
7. Tombol **Baca ulang dari ESP**, **Restart ESP**, dan **Hapus semua node di ESP ini** tersedia di bagian bawah.
8. Bagian **JSON terakhir dari broker** menampilkan payload terakhir yang diterima untuk topic node tersebut; bagian **Riwayat** mencatat kejadian dan balasan ESP terbaru.

Data dari sebuah node dianggap baru bila umurnya kurang dari `max(10 detik, 3 × interval)`. ESP dianggap online bila laporan terakhirnya kurang dari 40 detik.

## Topic MQTT

Semua topic kontrol memakai prefix `ctrl_base`:

| Topic | Arah | Fungsi |
|---|---|---|
| `<ctrl_base>/<id>/cmd` | laptop → ESP | Perintah dan perubahan parameter |
| `<ctrl_base>/<id>/state` | ESP → laptop | Balasan perintah dan info ESP |
| `<ctrl_base>/<id>/node/<n>` | ESP → laptop | Parameter aktif node ke-`n` |
| `<ctrl_base>/all/cmd` | laptop → semua ESP | Menanyakan ESP yang aktif (`{"op":"get"}`) |
| Topic data node | ESP → broker | Payload JSON hasil simulasi |

Perintah yang didukung: `get`, `set`, `relay`, `add`, `del`, `restart`, `reset`. Setiap perintah dikirim sebagai JSON dengan `id` unik, dan laptop menunggu balasan maksimal 8 detik. Perintah yang JSON-nya melebihi 1900 karakter ditolak agar muat di buffer MQTT ESP (2048 byte).

Web hanya menerima akses dari `localhost`/`127.0.0.1` dan menolak permintaan dari situs lain atau host jaringan.

## Troubleshooting

- **"Laptop belum tersambung ke broker"** — periksa koneksi internet, `host`, `port`, `user`, dan `pass`.
- **"Broker menolak koneksi"** — kredensial salah atau akun tidak diizinkan.
- **"sertifikat broker tidak cocok"** — broker memakai sertifikat di luar ISRG Root X1, atau jam sistem tidak benar.
- **"ESP tidak membalas dalam 8 detik"** — pastikan ESP menyala, tersambung ke broker, dan akun broker boleh menulis ke topic `<ctrl_base>/<id>/cmd`.
- **"Broker menolak subscribe"** — akun broker tidak punya izin baca topic tersebut.
- **"Topic sudah dipakai ..."** — dua node memakai topic data yang sama; ganti salah satu topic.
- **"Hanya bisa dibuka dari laptop ini"** — buka lewat `localhost` atau `127.0.0.1`, bukan alamat IP LAN.
- **Gagal memasang `paho-mqtt`** — pasang manual: `pip install "paho-mqtt>=2.0,<3"`.

## Keamanan

`webdumy.py` menyimpan kredensial broker di dalam kode. Jika repositori ini publik, ganti nilai `user`/`pass` dengan placeholder sebelum push, dan pertimbangkan memakai akun broker khusus dengan hak akses terbatas.
