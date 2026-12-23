# AnalizBul — Veri Deposu (Herkese Açık)

Bu depo iki şey içerir:
1. **Fiyat takip sistemi** — Türkiye'deki araştırma merkezlerinin analiz ücret sayfalarını otomatik olarak izler
2. **Yapılandırılmış JSON verileri** — AnalizBul mobil uygulamasının okuduğu dosyalar

---

## Depo Yapısı

```
analizbul-data/
  ├── tracker.py                  ← Ana çalıştırıcı
  ├── json_exporter.py            ← Uygulama için JSON çıktısı
  ├── diff_engine.py              ← Anlık görüntü karşılaştırma
  ├── price_merge.py              ← Fiyat değişikliklerini listeye işler
  ├── notifier.py                 ← Değişiklik bildirimleri
  ├── staging_ops.py              ← Tarama ve yayınlama (staging / main dallarına yazan tek yer)
  ├── requirements.txt
  │
  ├── config/
  │   └── centers.json            ← Merkez profilleri ve ayarları
  │
  ├── fetchers/
  │   ├── html_table.py           ← HTML tablo kazıyıcı (DPÜ İLTEM, ESOGÜ ARUM)
  │   ├── html_then_pdf.py        ← Dinamik PDF bağlantı + PDF okuyucu (AKÜ TUAM)
  │   └── manual.py              ← Manuel güncelleme hatırlatıcısı
  │
  ├── araclar/
  │   └── fiyat-tara.command      ← Mac'ten tarama (çift tıklanır)
  │
  ├── snapshots/                  ← Son bilinen sayfa durumları (otomatik güncellenir)
  │   ├── aku_tuam.json
  │   ├── esogu_arum.json
  │   └── dpu_iltem.json
  │
  └── data/                       ← 📱 Mobil uygulama bu klasörü okur
      ├── centers.json            ← Tüm merkez listesi
      ├── scan_status.json        ← Her merkezin son tarama sonucu (panel gösterir)
      ├── analyses/
      │   ├── aku_tuam.json       ← AKÜ TUAM fiyat listesi
      │   ├── esogu_arum.json     ← ESOGÜ ARUM fiyat listesi
      │   └── dpu_iltem.json      ← DPÜ İLTEM fiyat listesi
      └── history/
          ├── aku_tuam.json       ← AKÜ TUAM fiyat geçmişi
          ├── esogu_arum.json
          └── dpu_iltem.json
```

---

## Tracker Nasıl Çalışır?

```
GitHub Actions (Aralık–Şubat ve Mayıs–Temmuz, her Pazartesi) veya paneldeki "Tara" düğmesi
    ↓
tracker.py çalışır
    ↓
Her aktif merkez için:
    ├── Doğru fetcher'ı çağırır (html_table, html_then_pdf, manual)
    ├── Kayıtlı snapshot ile karşılaştırır
    ├── Değişiklik varsa → çalıştırma kaydına yazar
    ├── Yalnızca sayfada değişen fiyatları/satırları data/ listesine işler
    └── Snapshot'ı günceller
    ↓
git commit + push → staging (inceleme panelinden onaylanır)
```

`data/analyses/*.json` listeleri esas kabul edilir: panelde düzenlenen adlar, kategoriler,
gruplar ve elle eklenen analizler korunur. Güvenle eşleştirilemeyen değişiklikler
tahmin edilmez; panelin Değişiklikler sekmesinde **"elle kontrol edin"** uyarısı olarak
gösterilir. Bir merkezin sitesi açılmazsa diğer merkezler etkilenmez.

Karşılaştırma grubu sırayla şuradan önerilir: aynı adlı analiz → aynı merkez ve kategorideki
diğer analizler → `auto_categorizer.py` kuralları. Yalnızca paneldeki grup listesinde
(`data/keywords.json`) olan gruplar atanır. Panelde adı değiştirilen veya birleştirilen gruplar
`config/group_renames.json` ile izlenir. Değişiklikler sekmesinde ad, fiyat, kategori, birim, not
ve grup yayınlamadan önce düzeltilebilir.

---

## Kurulum ve Çalıştırma

```bash
git clone https://github.com/YOUR_USERNAME/analizbul-data
cd analizbul-data
pip install -r requirements.txt

# Tüm aktif merkezleri çalıştır
python tracker.py

# Belirli merkezler
python tracker.py aku_tuam eu_taum

# Tara ve sonucu staging'e gönder (--failed: yalnızca son taramada okunamayanlar)
python staging_ops.py scan aku_tuam

# Yalnızca bir merkezi yayınla (staging → main); diğerleri beklemede kalır
python staging_ops.py publish aku_tuam

# Testler
python -m unittest discover tests
```

---

## Yeni Merkez Eklemek

Panelde **Merkezler → + Yeni Merkez** ile ekleyin, sonra **Tara** deyin. Sayfanın yapısı özel
ayar istiyorsa `config/centers.json` içindeki girişi düzenleyin (ad ve linkler panelden gelir):

```json
{
  "id":          "yeni_merkez",
  "name":        "Üniversite MERKEZ",
  "university":  "Üniversite Adı",
  "city":        "Şehir",
  "url":         "https://merkez.edu.tr",
  "pricing_url": "https://merkez.edu.tr/fiyatlar/",
  "fetch_method": "html_table",
  "selector":    ".content table",
  "active":      true
}
```

Desteklenen `fetch_method` değerleri: `html_table`, `html_then_pdf`, `manual`

---

## GitHub'dan Açılmayan Siteler

Bazı üniversite siteleri yurt dışındaki GitHub sunucularını engelliyor. Bu merkezler için
Mac'te `araclar/fiyat-tara.command` dosyasına çift tıklayın: siteleri Mac'ten okur ve sonucu
staging'e yazar. Onay yine panelden verilir. Mac'te GitHub'a giriş yapılmış olmalıdır.

---

## Pilot Merkezler

| ID | Merkez | Yöntem | Durum |
|---|---|---|---|
| `aku_tuam` | AKÜ TUAM ⭐ | `html_then_pdf` | ✅ Aktif |
| `esogu_arum` | ESOGÜ ARUM | `html_table` | ✅ Aktif |
| `dpu_iltem` | DPÜ İLTEM | `html_table` | ✅ Aktif |

---

## Lisans

Veriler CC0 (kamu malı) lisansı altında sunulmaktadır.
Tracker kodu MIT lisansı altındadır.
