# Tez verisi: dondurma ve denetim

Tezdeki bütün analizler canlı veriden değil, tarihli ve özetli (SHA-256) tek bir kopyadan üretilir.

| Dosya | İşi |
|---|---|
| `freeze_snapshot.py` | Canlı klasörün belirli bir güne kadarki kopyasını alır, her dosyanın özetini ve kod sürümünü kaydeder |
| `coverage_report.py` | Dondurulmuş kopyada her serinin eksik saatlerini ve tutarlılığını raporlar |
| `veri_sozlugu.csv` | Serilerin birimi, kaynağı, yayım zamanı, teslimden 2 saat önce (T-2) bilinen son değeri ve uyarıları |

## Canlı sisteme etkisi

- Betikler canlı klasöre yazmaz. `epias.duckdb` yerinde açılmaz: salt okunur bağlantı bile saatlik yazmayı bekletebilir. Dosya, yazan yokken kopyalanır ve kopya açılır.
- Son gün en az 3 gün önce olmalıdır, çünkü saatlik ve günlük akış yalnızca bugünün ve dünün dosyalarını değiştirir.
- Kopyalama sırasında eski dosyalar değişirse (ör. backfill çalışıyorsa) kopya silinir ve betik hata verir.
- Kopyaya ve rapora son günden sonrası girmez. Ocak 2027 doğrulaması sürerken ocak sonuçları görülmemiş olur.

## Çalıştırma

Canlı akışın kullandığı klasörde dal değiştirilmez. Betikler ayrı bir klasöre alınır (Python 3.11+ ve `duckdb==2.0.1` gerekir):

    git fetch origin
    git worktree add --detach ../tez_kod origin/main
    python ../tez_kod/research/thesis_data/freeze_snapshot.py create --lake <LAKE_DIR> --out <hedef> --cutoff 2026-12-31 --repo . --dry-run
    python ../tez_kod/research/thesis_data/freeze_snapshot.py create --lake <LAKE_DIR> --out <hedef> --cutoff 2026-12-31 --repo .
    python ../tez_kod/research/thesis_data/coverage_report.py <hedef>/tez_veri_2026-12-31 --out <hedef>/kapsam_2026-12-31 --staging epias_dbt/models/staging

`--repo` ve `--staging`, kopyayı o anda canlı çalışan kod sürümüne bağlar. Tezde kopya, `snapshot.json` içindeki `data_id` ile anılır. Sonradan denetlemek için: `freeze_snapshot.py verify <kopya>`.

## Bilinen sınırlar

- Silver her saatin son çekilen değerini tutar. EPİAŞ'ın sonradan düzelttiği değerin ilk hâli (KGÜP, RES tahmini, arıza bitiş zamanı) kopyada yoktur.
- `stg_*` ve `mart_*` tabloları kopyaya girmez, Silver'dan yeniden kurulur. `gold_*` tabloları Python ile yazıldığı için ayrıca saklanır.
- Kopya tek diskte durursa yedeği yoktur. İkinci bir yere de kopyalanmalı ve orada `verify` çalıştırılmalıdır.
