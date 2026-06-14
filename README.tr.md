# Sunucusuz (Serverless) Akış İşleme Sistemi

> 🇬🇧 For the English version see [README.md](README.md).
> 📊 Bu dosya **sunum referansı** olarak hazırlanmıştır: her aracın ne işe
> yaradığı, nasıl kullanıldığı ve sunumda ne göstereceğiniz tek tek anlatılır.

---

## 1. Bir cümlede ne yapıyor?

Kafka'ya gelen olayları, **durumsuz (stateless)** ve **OpenFaaS uyumlu** bir
fonksiyondan geçiren; **en-az-bir-kez (at-least-once)** teslimat garantisi veren
ama **Redis tabanlı tekilleştirme (deduplication)** sayesinde çıktıda
**tam-bir-kez gibi** görünen, dağıtık bir **akış işleme (stream processing)**
sistemidir.

Tasarım hedefi nettir: **tek komutla ayağa kalkmak, tek komutla (veya tek tıkla)
demo yapmak ve canlı sunumda sorunsuz çalışmak.**

---

## 2. Sistem mimarisi (akış şeması)

```
  ┌──────────┐   events.raw    ┌──────────┐   HTTP POST    ┌─────────────────────┐
  │ üretici  │ ──────────────▶ │ invoker  │ ─────────────▶ │ fonksiyon           │
  │(producer)│                 │ (sidecar)│ ◀──── 2xx ───── │ (of-watchdog, py)   │
  └──────────┘                 └────┬─────┘                └─────────┬───────────┘
                                    │ offset'i SADECE                │ tekilleştirme
                                    │ 2xx sonrası commit et          │ + sayaç
                              (at-least-once)                        ▼
                                    │                           ┌─────────┐
                              events.dlq ◀── N denemeden sonra  │  Redis  │ (AOF)
                                                                └─────────┘
                          fonksiyon ── events.output ─▶ (idempotent, key=messageID)

  Gözlemlenebilirlik:  Prometheus (metrik) + Grafana (panolar) + Jaeger (izleme)
  Sürüş/Test:          Kontrol Paneli (web) veya loadgen (terminal)
```

**Veri yolu (bir mesajın hayatı):**
1. `producer` → `events.raw` topic'ine JSON mesaj yazar.
2. `invoker` mesajı çeker, fonksiyona HTTP POST eder.
3. `fonksiyon` Redis'e bakar: bu `messageID` daha önce görüldü mü?
   - **Evet** → atla, `200 duplicate` dön (hiçbir yan etki yok).
   - **Hayır** → 5 aşamayı çalıştır → `events.output`'a yaz → `messageID`'yi Redis'e kaydet.
4. `invoker`, fonksiyon **2xx** dönünce Kafka offset'ini ilerletir (commit).
5. Hata olursa → tekrar dene (retry) → çok denemeden sonra `events.dlq`'ya yolla.

---

## 3. Sistemi başlatma ve kapatma

### Başlatma (tek komut)

```bash
docker compose up -d --build
```

Bu komut tüm imajları derler ve 8 servisi başlatır. Topic'ler
(`events.raw`, `events.output`, `events.dlq`) otomatik oluşturulur.

Her şeyin **healthy** olduğunu kontrol edin:

```bash
docker compose ps
```

> Kafka ilk açılışta sağlık kontrolünü geçmek için ~15 saniye ister; `invoker`
> ve `function`'ın `healthy` olmasını bekleyin.

### Ölçekleme (chaos-function senaryosu için gerekli)

```bash
docker compose up -d --scale function=3
```

### Kapatma

```bash
docker compose down -v      # -v: Kafka/Redis verisini de siler (temiz başlangıç)
```

---

## 4. Araçlar (servisler): hangisi ne için, nasıl kullanılıyor?

Sistem 10 konteynerden oluşur. Aşağıdaki tablo **sunumda her birini tek cümleyle
tanıtmak** için referanstır.

| # | Servis | Ne işe yarar? | Nasıl/nerede görürsünüz? |
|---|--------|---------------|--------------------------|
| 1 | **kafka** | Olay kuyruğu (message broker). KRaft modunda, Zookeeper'sız tek broker. 3 topic tutar: `events.raw` (giriş), `events.output` (çıkış), `events.dlq` (hatalı mesajlar). | Doğrudan UI yok; mesaj akışını **Kontrol Paneli → Live Message Feed**'den izlersiniz. |
| 2 | **kafka-init** | Açılışta 3 topic'i oluşturup kapanan tek seferlik yardımcı konteyner. | `docker compose logs kafka-init` |
| 3 | **redis** | Tekilleştirme deposu. `dedup:{messageID}` anahtarlarını (TTL'li) ve kategori sayaçlarını tutar. AOF ile kalıcı. | Chaos senaryosunda "öldürülen" bileşen. |
| 4 | **function** | İşin kalbi. of-watchdog HTTP modunda çalışan, **durumsuz**, OpenFaaS uyumlu Python fonksiyonu. 5 aşamalı işlem hattını çalıştırır. `--scale` ile çoğaltılabilir. | Metrikleri Grafana'da; izleri (trace) Jaeger'da `stream-function` olarak. |
| 5 | **invoker** | Kafka tüketici "sidecar"ı. `events.raw`'ı dinler, fonksiyonu HTTP ile çağırır, **2xx sonrası commit** yapar, hata olursa retry/DLQ yönetir. | Jaeger'da `stream-invoker`; metrikleri Grafana'da. |
| 6 | **prometheus** | Metrik toplayıcı. function ve invoker'ın `/metrics` uçlarını kazır (scrape). | http://localhost:9090 — sorgu yazıp Execute. |
| 7 | **grafana** | Metrik panoları. Veri kaynağı ve "Stream Processing" panosu **otomatik** sağlanır (manuel kurulum yok). | http://localhost:3000 — panel hazır gelir. |
| 8 | **jaeger** | Dağıtık izleme (tracing). Bir mesajın invoker→function yolculuğunu span'ler halinde gösterir. | http://localhost:16686 |
| 9 | **control-panel** | **Web kontrol paneli** (FastAPI + tek sayfa). Test senaryolarını tek tıkla çalıştırır, canlı metrik ve mesaj akışı gösterir. Sunumun ana ekranı. | http://localhost:8090 |
| 10 | **loadgen** | Komut satırı mesaj üreticisi/doğrulayıcısı. Panelin terminal karşılığı; `producer.py` ve `verify_output.py`. | `docker compose run --rm loadgen ...` |

### Adresler (sunumda açacağınız sekmeler)

| Araç | Adres | Sunumdaki rolü |
|------|-------|----------------|
| **Kontrol Paneli** | **http://localhost:8090** | **ANA EKRAN** — senaryoları buradan çalıştırın |
| Grafana | http://localhost:3000 | Canlı metrik panoları (görsel etki) |
| Jaeger | http://localhost:16686 | Bir mesajın uçtan uca izi |
| Prometheus | http://localhost:9090 | (opsiyonel) ham metrik sorgusu |

---

## 5. ⭐ Kontrol Paneli — sunumun ana aracı

**http://localhost:8090** adresini açın. Panel üç bölümden oluşur:

### 5.1. Test Senaryoları (sol taraf)
Her senaryo **tek tıkla** çalışır, canlı log akıtır ve sonunda
**PASSED ✅ / FAILED ❌** der. Her test başladığında metrik sayaçları
**otomatik sıfırlanır** (o testin kendi rakamlarını görürsünüz).

| Senaryo | Ne gönderir? | Ne kanıtlar? | Beklenen sonuç |
|---------|--------------|--------------|----------------|
| **Demo (100 / 30 tekrar)** | 100 mesaj, 30'u tekrar | Temel tekilleştirme | 70/70 benzersiz çıktı, 30 tekrar atlandı |
| **All Duplicates (50 aynı id)** | Aynı id 50 kez | Ağır tekrar altında dedup | 50 mesajdan **1** çıktı |
| **Idempotency (aynı parti 2×)** | Aynı 30 mesaj iki kez | Tekrar gönderim yeni çıktı üretmez | 30 → tekrar sonrası hâlâ **30** |
| **All Filtered (aralık dışı)** | 40 mesaj, hepsi aralık dışı | İş kuralı filtresi | **0** çıktı (hepsi düşürüldü) |
| **Malformed → DLQ** | 20 bozuk mesaj | Doğrulama + DLQ yolu | 0 çıktı, **20/20 DLQ** |
| **Load Test (500 msg/s)** | 10 sn yüksek hız | Yük altında kayıpsızlık | Gönderilenin tamamı çıkar |
| **Chaos: Kill Redis** | Yük + Redis'i öldür | Bileşen arızası → sıfır kayıp | Redis öldü/geldi, tüm mesajlar çıktı |
| **Chaos: Kill Replica** | Yük + bir replikayı öldür | Replika arızası → sıfır kayıp | (≥2 replika gerekir) tüm mesajlar çıktı |

> **Chaos senaryoları** için panel host'un Docker soketine bağlanır (compose'da
> ayarlı) ve gerçekten konteyner durdurur/öldürür. `chaos-function` için önce:
> `docker compose up -d --scale function=3`.

#### Her testin amacı, beklenen sonucu ve neyi kanıtladığı (detaylı)

Aşağıda her senaryo için **niçin var → ne gönderir → sonuç ne olmalı → bu sonuç
neyi kanıtlar** ayrı ayrı açıklanır. Sunumda bir senaryoyu çalıştırırken bu
açıklamayı sözlü olarak verebilirsiniz.

**1) Demo (100 mesaj / 30 tekrar)**
- **Amaç:** Sistemin temel kabul testi (headline). Tekilleştirmenin tipik bir
  karışık yükte çalıştığını göstermek.
- **Gönderilen:** 70 benzersiz `messageID` + 30 tanesi bu 70'in tekrarı = 100 mesaj.
- **Beklenen sonuç:** `events.output`'ta **tam 70 farklı çıktı**; 30 tekrar atlandı.
  Panel: `PASSED ✅ 70/70 unique outputs, 30 duplicates skipped`.
- **Kanıtladığı:** En-az-bir-kez teslimat + Redis dedup birlikte çalışınca çıktı
  **tam-bir-kez** gibi görünür. (Hata: çıktı > 70 ise dedup sızdırmış, < 70 ise
  mesaj kaybolmuş demektir.)

**2) All Duplicates (50 aynı id)**
- **Amaç:** Tekilleştirmeyi en uç senaryoda zorlamak.
- **Gönderilen:** Tamamen **aynı** `messageID` ile 50 mesaj.
- **Beklenen sonuç:** Sadece **1** çıktı; diğer 49'u "duplicate" olarak atlanır.
  Panel: `... 50 identical messages produced 1 distinct output (1 expected)`.
- **Kanıtladığı:** İlk mesaj işlenip ID Redis'e yazıldıktan sonra aynı ID'li her
  şey yan etkisiz reddedilir — dedup deterministiktir.

**3) Idempotency (aynı parti 2 kez)**
- **Amaç:** Tekrar gönderimin (replay) yeni çıktı üretmediğini kanıtlamak —
  idempotency'nin doğrudan ispatı.
- **Gönderilen:** 30 benzersiz mesaj → tamamı → **sonra aynı 30 mesaj tekrar**.
- **Beklenen sonuç:** 1. parti **30** çıktı; ikinci parti tamamen tekrar olduğu
  için çıktı sayısı **değişmez, hâlâ 30**. Panel:
  `batch 1 = 30 outputs; after replay still 30 (unchanged => idempotent)`.
- **Kanıtladığı:** Sistem yeniden çalıştırılsa/mesajlar yeniden gönderilse bile
  çıktı çoğalmaz. Bu, "önce yaz sonra sakla" takasının pratikte güvenli olmasının
  sebebidir.

**4) All Filtered (aralık dışı)**
- **Amaç:** İş kuralı filtresinin (2. aşama) çalıştığını göstermek.
- **Gönderilen:** 40 **benzersiz** ama `payload.value` değeri `[0,1000]` aralığı
  **dışında** mesaj.
- **Beklenen sonuç:** **0 çıktı** — hepsi filtreyle düşürülür (sayılır ama yazılmaz,
  DLQ'ya da gitmez). Panel: `40 out-of-range messages produced 0 outputs (0 expected)`.
- **Kanıtladığı:** Geçerli ama iş kuralına uymayan veriler sessizce ve doğru
  biçimde elenir; bunlar hata değildir (DLQ'ya gitmemeleri bilinçlidir).

**5) Malformed → DLQ (bozuk mesaj)**
- **Amaç:** Hata yönetimini ve Dead Letter Queue (DLQ) yolunu göstermek.
- **Gönderilen:** 20 **geçersiz** mesaj (örn. `payload` alanı eksik) → fonksiyon
  `400` döner → invoker DLQ'ya yönlendirir.
- **Beklenen sonuç:** **0 çıktı**, `events.dlq`'da **20/20 kayıt**. Panel:
  `output=0 (0 expected), DLQ=20/20`. Canlı akışta `events.dlq` sekmesinde
  kırmızı DLQ etiketleriyle görünür.
- **Kanıtladığı:** Hatalı mesajlar hattı **tıkamaz**; ayrılır, saklanır ve offset
  ilerler (pipeline akmaya devam eder). Hiçbir mesaj sessizce kaybolmaz.

**6) Load Test (500 msg/s, 10 sn)**
- **Amaç:** Yüksek hız altında performans ve **kayıpsızlığı** ölçmek.
- **Gönderilen:** ~10 saniye boyunca saniyede ~500 benzersiz mesaj (~5.000 mesaj).
- **Beklenen sonuç:** Gönderilenin **tamamı** `events.output`'a çıkar (kayıp yok).
  Panel: `5000/5000 messages came out (no loss)`.
- **Kanıtladığı:** Sistem sürekli yük altında veri kaybetmeden çalışır. Grafana'da
  throughput ve P50/P99 gecikme eğrileri bu sırada yükselir (görsel etki).

**7) Chaos: Kill Redis**
- **Amaç:** Bir altyapı bileşeni (Redis) çökünce **sıfır veri kaybı** olduğunu
  kanıtlamak.
- **Gönderilen:** 150 mesaj gönderilir; ortasında **Redis durdurulur** (~6 sn),
  sonra geri başlatılır.
- **Beklenen sonuç:** Redis yokken fonksiyon commit edemez → `5xx` → invoker
  **retry** yapar ve **offset'i commit etmez** (mesaj kaybolmaz). Redis gelince
  her şey boşalır. Panel: `Redis died and recovered; 150/150 messages came out (zero loss)`.
- **Kanıtladığı:** "2xx sonrası commit" tasarımı sayesinde bir bağımlılık geçici
  düşse bile mesajlar yeniden işlenir; **hiçbir mesaj kaybolmaz.**

**8) Chaos: Kill a Function Replica**
- **Amaç:** Bir işleme replikası çökünce trafiğin sürdüğünü ve **kayıp olmadığını**
  kanıtlamak. (**Önce ≥2 replika gerekir:** `docker compose up -d --scale function=3`.)
- **Gönderilen:** 300 mesaj; ortasında bir function replikası **öldürülür**.
- **Beklenen sonuç:** O an o replikaya giden istek başarısız olur → invoker retry
  yapar → istek sağlıklı bir replikaya düşer (Docker DNS round-robin). Panel:
  `One replica killed; 300/300 messages came out (zero loss)`.
- **Kanıtladığı:** Durumsuz fonksiyon + retry sayesinde sistem yatay olarak
  dayanıklıdır; bir replikanın ölümü ne kayba ne de kesintiye yol açar.

> **Özet beklenti tablosu** (sunumda "ne görmeliyiz" sorusuna hızlı cevap):
>
> | Test | Çıktı | DLQ | Anlamı |
> |------|-------|-----|--------|
> | Demo | 70 | 0 | dedup çalışıyor |
> | All Duplicates | 1 | 0 | aşırı tekrar elendi |
> | Idempotency | 30 → 30 | 0 | replay çıktı üretmez |
> | All Filtered | 0 | 0 | iş kuralı filtreledi |
> | Malformed | 0 | 20 | hatalılar DLQ'ya gitti |
> | Load | tümü | 0 | yük altında kayıpsız |
> | Chaos Redis | tümü | 0 | Redis çökmesi kayıpsız |
> | Chaos Replica | tümü | 0 | replika çökmesi kayıpsız |
>
> Hepsi panelde **PASSED ✅** ile biter. Herhangi biri **FAILED ❌** derse, log
> satırı beklenen vs. gerçek sayıyı gösterir (örn. "got 68, expected 70").

### 5.2. Canlı Metrikler (sağ üst)
Prometheus'tan 2 sn'de bir çekilen sayaçlar:
- **Processed / Deduplicated / Written / Filtered / DLQ** — kümülatif sayaçlar
  (her testin başında 0'dan başlar; **Reset** butonuyla da elle sıfırlanabilir).
- **Replicas** — anlık function replika sayısı.
- **msg/s (throughput), P50/P99 (gecikme), Dedup rate, Inflight** — anlık değerler.

### 5.3. Canlı Mesaj Akışı (sağ alt)
`events.output`, `events.dlq`, `events.raw` topic'lerine düşen mesajlar canlı
tablo olarak akar. Sekmeyle topic değiştirilir. Bir senaryo çalışırken mesajların
gerçek zamanlı geldiğini gösterir.

---

## 6. 🎤 Adım adım sunum senaryosu (önerilen akış)

**Sunum öncesi (izleyici yokken):**
```bash
docker compose up -d --build
docker compose up -d --scale function=3      # chaos-function için
docker compose ps                            # hepsi (healthy) mi?
```
Tarayıcıda 3 sekme açın: **8090 (panel)**, **3000 (Grafana)**, **16686 (Jaeger)**.

**Sunum sırasında:**

1. **Mimariyi anlatın** (bu README'deki şema). Tek cümle:
   *"Kafka, durumsuz bir OpenFaaS fonksiyonunu çağıran özel bir invoker'ı besliyor;
   Redis sayesinde en-az-bir-kez teslimattan çıktıda tam-bir-kez sonuç alıyoruz."*

2. **Kontrol Paneli'ni açın** (8090). Senaryo listesini gösterin.

3. **Demo senaryosunu çalıştırın** → canlı log akar → **PASSED ✅ (70/70)**.
   Sağdaki **Canlı Metrikler**'in 0'dan 70/30'a çıktığını gösterin.

4. **Canlı Mesaj Akışı** sekmesinde `events.output`'a mesajların aktığını gösterin.
   İsterseniz `events.raw`'a geçip giriş tarafını da gösterin.

5. **Tekilleştirmeyi kanıtlayın:** "All Duplicates" senaryosunu çalıştırın →
   50 aynı mesaj → **1 çıktı**. "Idempotency" ile pekiştirin (30 → 30, değişmez).

6. **Hata yönetimini gösterin:** "Malformed → DLQ" → 0 çıktı, 20 DLQ.
   Canlı akışta `events.dlq` sekmesine geçip kırmızı DLQ kayıtlarını gösterin.

7. **Grafana'ya geçin** (3000 → "Stream Processing" panosu) → aynı rakamların
   görsel panolarda (throughput, P50/P99, dedup oranı) yansıdığını gösterin.

8. **Jaeger'a geçin** (16686 → Service: `stream-invoker` → **Find Traces**) →
   bir izi açın → invoker span'inin içinde function span'i: *"bir mesajın uçtan
   uca dağıtık izi."*

9. **Güçlü final — dayanıklılık:** Panelde **Chaos: Kill Redis** çalıştırın →
   loglar Redis'in öldüğünü, invoker'ın retry yaptığını, geri gelince tüm
   mesajların çıktığını gösterir → **sıfır veri kaybı**. Ardından **Chaos: Kill
   Replica** ile aynısını function tarafında gösterin.

**Kapatma:** `docker compose down -v`

---

## 7. Terminal ile kullanım (panel yerine)

Panel kullanmak istemiyorsanız, aynı testleri terminalden de çalıştırabilirsiniz.

### 7.1. Klasik demo
```bash
# Her çalıştırmada benzersiz önek üretin (sayım kesin kalsın):
PREFIX="demo-$(date +%s)"
docker compose run --rm loadgen producer.py --count 100 --duplicates 30 --prefix $PREFIX
docker compose run --rm loadgen verify_output.py --expect-unique 70 --expect-total 100 --prefix $PREFIX
# Beklenen: DEMO PASSED ✅ (70/70 unique outputs, 30 duplicates skipped)
```

> **Windows / PowerShell** için hazır script: `.\demo.ps1` (her çalıştırmada
> sistemi hazırlar, benzersiz önekle demoyu çalıştırır, PASS/FAIL basar).
> Temiz başlangıç için: `.\demo.ps1 -Fresh`.

### 7.2. producer.py senaryo modları
`loadgen/producer.py` farklı senaryo modlarını destekler (`--mode`):

| Komut | Ne yapar |
|-------|----------|
| `producer.py --mode demo --count 100 --duplicates 30` | 70 benzersiz + 30 tekrar |
| `producer.py --mode all-duplicate --count 50` | Hepsi aynı id (1 çıktı beklenir) |
| `producer.py --mode all-filtered --count 40` | Hepsi aralık dışı (0 çıktı) |
| `producer.py --mode malformed --count 20` | Bozuk mesajlar (DLQ'ya gider) |
| `producer.py --rate 500 --duration 30` | Yük testi (500 msg/s, 30 sn) |

Hepsinde `--prefix` ile çalıştırmayı izole edebilirsiniz.

### 7.3. Chaos (terminal)
```bash
docker compose up -d --scale function=3
bash chaos/kill-redis.sh        # yük + Redis öldür → sıfır kayıp
bash chaos/crash-function.sh    # yük + replika öldür → sıfır kayıp
```

### 7.4. Birim testler
```bash
# fonksiyon (5 aşama + tekilleştirme mantığı):
docker compose run --rm --no-deps --entrypoint "" function python -m pytest -q
# invoker (retry/DLQ kararları):
docker run --rm --entrypoint "" stream-processing-invoker:latest python -m pytest -q
```

---

## 8. Fonksiyonun 5 aşaması (işin detayı)

Fonksiyon her yeni mesajda sırayla şu aşamaları çalıştırır
([function/stages.py](function/stages.py)):

1. **Doğrula (Validate)** — JSON ayrıştır; `messageID` + `payload` zorunlu;
   bozuksa `400` döner (invoker DLQ'ya yollar).
2. **Filtrele (Filter)** — `payload.value` değeri `[0, 1000]` aralığı dışındaysa
   kaydı düşür. Filtrelenenler **sayılır ama yazılmaz** (ACK'lenir, DLQ'ya gitmez).
3. **Dönüştür/Zenginleştir** — `category`'yi normalize et, `processed_at` (UTC)
   ekle, `value_bucket` (low/medium/high) türet.
4. **Topla (Aggregate)** — `HINCRBY stats:category {kategori} 1`: durumsuz bir
   fonksiyon üzerinde **durumlu (stateful) sayaç** örneği.
5. **Yaz (Write)** — zenginleştirilmiş kaydı `events.output`'a, **`messageID` ile
   anahtarlanmış** ve **idempotent** üretici ile yaz.

---

## 9. Akademik kalp: en-az-bir-kez + tekilleştirme takası

Bu projenin teorik merkezi, dört işlemin **sırası** ve **offset'in ne zaman
commit edildiğidir** (detay: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)):

```
1. EXISTS dedup:{messageID}        # salt-okunur kontrol → varsa: atla, 200 duplicate
2. doğrula → filtrele → dönüştür → zenginleştir → topla
3. events.output'a ÜRET            # önce YAZ (idempotent, key=messageID)
4. dedup.lua: marker SET + sayaç INCR  # SONRA sakla (atomik)
5. invoker offset'i commit eder    # SADECE 2xx sonrası
```

**Neden ID'yi yazmadan *sonra* saklıyoruz?**

| Sıralama | Çökme riski | Sonuç |
|----------|-------------|-------|
| Önce ID'yi sakla, sonra yaz | sakladıktan sonra, yazmadan çök | **mesaj kaybolur** (replay marker'ı görür, atlar) |
| **Önce yaz, sonra sakla** (bizim seçim) | yazdıktan sonra, saklamadan çök | **olası 1 tekrar çıktı** (replay tekrar üretir) |

Biz **"önce yaz, sonra sakla"** seçtik: **kayıp kabul edilemez, tekrar telafi
edilebilir.** Çıktı `messageID` ile anahtarlandığı ve üretici idempotent olduğu
için bu olası tekrar aşağı akışta yutulur. Demo 0 tekrar sızdığını, chaos testleri
0 kayıp olduğunu kanıtlar.

**Atomik saklama (Lua):** marker yazımı + sayaç artışı tek bir Redis Lua
script'inde ([function/dedup.lua](function/dedup.lua)) yapılır; böylece ikisi
asla yarım uygulanmaz (sayaçta TOCTOU yok).

---

## 10. Başarı kriterleri (proje önerisi)

| Hedef | Durum |
|-------|-------|
| Tekrar eleme > %95 | Deterministik demoda **%100** (70/70) |
| Sürdürülebilir throughput ≥ 1.000 msg/s | bkz. [docs/BENCHMARKS.md](docs/BENCHMARKS.md) * |
| P99 gecikme < 100 ms @ 500 msg/s | Fonksiyon gecikmesi **P50 ~7.5 ms, P99 < 20 ms** |
| Tek bileşen arızasından sonra veri kaybı yok | **Doğrulandı** — chaos-redis, chaos-function |

> *Not (dürüst analiz): Throughput, tek süreçli Python invoker CPU'ya bağlı
> olduğu için bu kurulumda **~340–375 msg/s** ile sınırlıdır. Fonksiyonun kendi
> gecikmesi mükemmeldir; darboğaz invoker'dır. Gerçek çözüm invoker'ı yatay
> ölçeklemektir (partition başına bir tane). Detay: [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

---

## 11. Proje yapısı

```
function/      of-watchdog handler, 5 aşama, dedup.lua, idempotent sink, metrikler, OTel
invoker/       Kafka tüketici sidecar: HTTP çağrı, 2xx-sonrası-commit, retry/backoff, DLQ
loadgen/       producer.py (demo + yük + senaryolar) + verify_output.py (kabul testi)
control-panel/ Web arayüz: FastAPI backend (senaryo/metrik/akış) + tek sayfa HTML/JS
observability/ prometheus.yml + otomatik sağlanan Grafana veri kaynağı & panosu
chaos/         kill-redis.sh, crash-function.sh  (veri kaybı yok kanıtları)
docs/          ARCHITECTURE, API, BENCHMARKS, UPGRADE_TO_K8S
demo.ps1       Windows için tek komutluk demo script'i
```

---

## 12. Sorun giderme

| Belirti | Sebep / Çözüm |
|---------|---------------|
| `Cannot connect to the Docker daemon` | Docker Desktop'ı başlatın, balina simgesi oturana kadar bekleyin. |
| Servisler `starting` / `unhealthy` takılı | `docker compose logs <servis>`. Kafka ilk açılışta ~15 sn ister. |
| Panel (8090) açılmıyor | `docker compose ps control-panel` healthy mi? Değilse `docker compose logs control-panel`. |
| Grafana panoları boş | Prometheus hedefleri http://localhost:9090/targets adresinde `up` mı? Değilse Prometheus'u yeniden başlatın. |
| Panelde metrikler sıfırlanmıyor | Sayaçlar her testin başında otomatik 0'dan başlar; ayrıca **Reset** butonu var. (Prometheus ham sayacı artmaya devam eder — bu normaldir.) |
| Demo 70'ten az gösteriyor | Mesajlar hâlâ yolda — doğrulayıcıyı tekrar çalıştırın; veya servisler henüz hazır değil. |
| Demo 70'ten fazla gösteriyor (terminal) | Öneksiz çalıştırdınız; eski çıktılar da sayıldı. `--prefix` kullanın veya `docker compose down -v && up` ile temiz başlayın. |
| `chaos-function` "≥2 replica gerekli" diyor | Önce: `docker compose up -d --scale function=3`. |
| Port kullanımda | 8090/3000/9090/16686/29092'yi tutan süreci durdurun ya da `docker-compose.yml`'de portu değiştirin. |

---

## 13. Neden OpenFaaS Kafka Connector yerine özel invoker?

Fonksiyon gerçekten OpenFaaS uyumludur (`of-watchdog` HTTP modu, `python3-http`
ile aynı handler sözleşmesi); gerçek bir OpenFaaS kümesine değişmeden taşınabilir
([docs/UPGRADE_TO_K8S.md](docs/UPGRADE_TO_K8S.md)). **Demo** için onu kendi Kafka
invoker sidecar'ımızla sürüyoruz; çünkü connector'ı zaman baskısı altında
güvenilir ayağa kaldırmak zordur — bu, projenin belgelenmiş ve bilinçli yedek
çözümüdür ve offset commit zamanlaması üzerinde tam kontrol verir (en-az-bir-kez
garantisinin kalbi).
