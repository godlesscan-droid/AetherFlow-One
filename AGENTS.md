# AetherFlow-One — çalışma hafızası ve bağlayıcı proje kuralları

Son güncelleme: 30 Kasım 2026. Yeni oturumlarda önce bu dosyayı oku. Tamamlanan işleri yeni hata kanıtı olmadan tekrar başlatma. Bu belge çalışma hafızasıdır; kodun veya canlı durumun doğrulanması yerine geçmez. Kullanıcının sonraki açık kararları önceliklidir.

## 1. GitHub / Oracle görev ayrımı

- Aktif özel depo: godlesscan-droid/AetherFlow-One; Oracle çalışma kökü: /opt/aetherflow-one.
- Doğru çalışan kaynak Oracle'dadır. Oracle kaynak snapshot'ı GitHub main'e aktarılmıştır; runtime bağımlılıkları eksiktir ve otomatik dağıtım yetkisi yoktur. Main'i Oracle üzerine otomatik çekme veya dağıtma.
- GitHub kod geliştirme, kaynak/sürüm kontrolü ve test raporları merkezi; Oracle çalışma, test, veri toplama, araştırma ve sanal işlem sunucusudur. GitHub Actions kotası kullanılmayacak.
- Sürekli Tabby/SSH kod yapıştırma yöntemine dönme. Gerekli ilk aktarım/bağlantı kurulumu dışında GitHub üzerinden yönet. Oracle SSH erişimini veya otomatik senkronizasyonu doğrulanmadan var sayma.
- Önce çalışan kaynakları güvenli şekilde dışa aktar; GitHub'daki eski sürümü koru; bağımlılıkları, dosya hash'lerini ve servis giriş noktalarını doğrula. Eski dosyaları yalnız gereksiz oldukları doğrulandıktan sonra kaldır. Test başarısızsa dağıtma. Çalışan servisleri gereksiz durdurma.
- Ham piyasa verileri, arşivler, PostgreSQL/SQLite, açık pozisyonlar, bakiyeler, işlem geçmişi, şifreler/API anahtarları ve Python ortamları Oracle'da kalır. GitHub'a yalnız güvenli kaynak, model tanımları, testler, gizli bilgi içermeyen yapılandırma/servis tanımları ve özet raporlar aktarılır.
- Önceki AetherFlow CI düzeni yeni AetherFlow-One için doğrulanmış değildir; yeniden kullanmadan önce kontrol et. Eski proje ile yeni projeyi karıştırma.

## 2. Dört dondurulmuş SHORT referans modeli

| Model | TP | STOP | Erken kârlı | Erken zararlı | Kapanan | Geçmiş net USDT | Filtreler |
|---|---:|---:|---:|---:|---:|---:|---|
| STOP7_FULL (168/7) |168|7|35|3|213|583.03373425|ABCDEFGHI|
| WITHOUT_UNVERIFIED_TECH (168/14) |168|14|35|3|220|568.84440204|ACDFGHI|
| PRICE_ONLY (168/28) |168|28|35|3|234|539.66091774|DGHI|
| ORIGINAL_STOP38 (168/38) |168|38|35|4|245|516.97627832|yok|

- Sabit geçmiş kohort: 328 aday. Bu sonuçlar bağımsız ileri test garantisi değildir.
- Şimdiki tek hedef dört modeli hatasız test etmek; yeni model/filtre/optimizasyon, eşik ve risk değişikliği yok. %5 portföy riski araştırması askıda.
- Orijinal tam hassasiyetli eşikler, AND/OR filtre mantığı, eksik veri kuralları, ana giriş koşulları, adaptif HYBRID TP/STOP, BTC erken çıkış ve tekrar işlem kuralları korunur. Sayısal eşikleri hafızadan yeniden kurma; dondurulmuş kaynakları doğrula.
- Her model ayrı 500 USDT başlangıç, 10x kaldıraç, %0.50 işlem başına risk, %3 günlük zarar sınırı, %10 drawdown sınırı. Mevcut komisyon %0.05/işlem tarafı, slippage %0.02. Funding güncel sanal net PnL'ye dahil değil; bilinen sınırlama. Gerçek emir kapalı.
- Kanıtlanmış hataları raporla, kullanıcı onayı olmadan çalışan sisteme düzeltme uygulama. Geçmiş veriler yalnız somut hata çözümüne gerekliyse kullanılır; arşivleri gereksiz açma. Açık pozisyonları ve bakiyeleri sıfırlama.

## 3. Son doğrulanmış durum (30 Kasım, anlık rapor; canlı durum değildir)

- Oracle araştırma dizini: data/short280-phase1.wtndovb7/; frozen_feature_engine.py, phase45-frozen-evaluator.py, phase70-preentry.py, phase71-admission.py, phase72-paper-ledger.py, phase73-execution.py; ops/six_portfolios.py. Sanal SQLite: prospective-evidence/paper-forward.sqlite.
- Dört filtre hash'i eşleşti, 150 aday x 4 model = 600/600 karar uyumu, 0 uyuşmazlık. Bu test matematiksel özellik doğruluğunun bağımsız ispatı değildir. Önceki CVD ve teknik özellik düzeltmelerini gereksiz tekrarlama; yeni veri eksikliğini tek başına hata sayma.
- Matrix OOM düzeltmesi: MemoryMax 2G. Çift kapanış/bakiye kredisi hatası giderildi; izole testler 25/25. Kalıcı preentry servis/timer kuruldu. phase73-execution.py düzeltilmiş SHA256: 41065ea7e1990d85aa2f3a74fdb14687bea11a5fc959f94b5b8080e4c4226807.
- Son 23:32 TSİ sanal rapor: 157 açık pozisyon, aynı LSK SHORT fırsatı 4 hesapta SL; her hesap 498.1065196059551 USDT, PnL -1.8934803940448872 USDT, bakiye farkı sıfır. Bu, ilk kapanış sonrası hesap mutabakatıdır; mum bazında ilk dokunuş ve tüm işlem kuralları henüz doğrulanmış değildir.
- Kalan doğrulamalar: gerçek mumla giriş/STOP/TP ve miktar/geometri uyumu (ilk LSK STOP), BTC erken çıkış, geçmiş ile güncel aynı mum TP/STOP belirsizliği ve erken çıkış zaman farkı, net PnL mutabakatı. Yeni testlerin kapsamı yalnız kalan veya somut yeni hata gösteren konular. Funding sınırlamasını raporla; izinsiz kural değişikliği yok.

## 4. Bir sonraki işlem

Oracle çalışan son sürümünü GitHub'a güvenli aktarma ve eski kaynakları doğruladıktan sonra ayırma. Oracle erişimi/doğrudan çalıştırma yetkisi ve güncel otomasyon henüz doğrulanmadı. Bu dosyanın eklenmesi kaynak aktarımı, servis değişikliği veya canlı dağıtım anlamına gelmez. İlerlemeyi bu dosyada güncelle; önceki tamamlanmış işleri tekrar başlatma.

### Aktarım hazırlığı

- 30 Kasım 2026: `backup/pre-oracle-sync-20261130` ve `import/oracle-runtime-20261130` dalları 334b0de commit'inden oluşturuldu. Ana dalın eski koduna dokunulmadı.
- Sıradaki zorunlu adım: Oracle'dan kaynak dosyalarının salt okunur, ayrı bir paket olarak alınması; içerik ve bağımlılık incelemesi yapılmadan GitHub'a kod yüklenmeyecek. Oracle'a doğrudan erişim yok; bir defalık kullanıcı aktarımı gerekli. Çalışan servisleri değiştirme.

### Kaynak paketi ve arşiv ayrımı

- 30 Kasım: Oracle'dan `aetherflow-oracle-source.tar.gz` alındı; 55 dosya, 156170 bayt, SHA256 `2f90c65c7f42eb1c5af14f4f3edadf9a7d022abbc877f2fd60655ba1d54fb49e`. Paket 49 Python dosyası içerir; AST ayrıştırması hatasız, dört kural hash'i ve frozen_feature_engine/phase73 hash'leri eşleşti. Bu kontrol tam çalışma testi değildir. Kaynakların GitHub'a tam aktarımı henüz doğrulanmadı.
- Önceden arşivlenen `phase6-price-pilot.tar.gz` (geçmiş mumlar) ve `phase24-full-funding-history.tar.gz` (geçmiş funding) Oracle'daki `/opt/aetherflow-one/retired-research/20261130T162706Z/` dizininde korunacak. Güncel kaynak aktarımı için arşiv açma gerekmez. Phase54 dosyası geçmiş araştırma çalıştırılırsa mum arşivine ihtiyaç duyar; Phase71 yalnız num/known/acceleration/route fonksiyonlarını AST ile alır ve geçmiş araştırma girişini çalıştırmaz. Phase55 de Phase53'ten yalnız fonksiyonları alır. Tarihsel tekrar testi gerektiğinde yalnız gereken dosyayı oku/çıkar; canlı modele müdahale etme. Tam geçmiş doğrulama için ek veri ve diğer araştırma çıktıları gerekebilir.

### Aktarım paketi hazır — henüz GitHub'a yüklenmedi

- Güvenli kaynak paketi `aetherflow-github-import.zip`: SHA256 `639f701080c125cd330a3f8494931d202075b442503f6c8603084fd9b729428f`, 57 dosya (54 byte-identical Oracle kaynağı + 3 dokümantasyon/manifest dosyası). Orijinal `short200-phase45-frozen-evaluator.json` geçmiş aday kayıtları içerdiği için pakete alınmadı; yalnız ayrı model özeti `docs/frozen-model-specification.json` var. Orijinal runtime dosyası Oracle'da korunur; özet onun yerine dağıtılmaz. Servis tanımları ve gizli bilgi içermeyen gerekli runtime config ayrıca doğrulanmalıdır. Bu snapshot dağıtılabilir tam sürüm değildir.
- GitHub bağlantısı yerel ZIP dosyasını doğrudan toplu yükleyemiyor. Aktarım için kullanıcı GitHub tarayıcısında ZIP içinden `data`, `ops`, `docs` klasörlerini yalnız `import/oracle-runtime-20261130` dalına yükleyecek. Yükleme sonra dosya hash'leri/bağımlılıklar doğrulanacak. Ana dal, eski yedek ve Oracle çalışan sistem korunacak.

### Kaynak aktarımı doğrulandı

- Kullanıcı `import/oracle-runtime-20261130` dalına paketi yükledi. GitHub'da 57/57 dosya, yerel ZIP'ten hesaplanan Git blob SHA-1 ile tek tek karşılaştırıldı: 54/54 orijinal kaynak + 3/3 belge eşleşti, eksik ve farklı dosya 0. Ana dalın kodu değiştirilmedi; eski yedek korundu.
- Bu kaynak snapshot'ı henüz dağıtılabilir sürüm değildir: Phase70 için orijinal `short200-phase45-frozen-evaluator.json`, Phase55 için ayrıca `short200-phase53-technical-parity.json`, `config/paper.json` güvenli yapılandırma ve çalışma servis/timer tanımları Oracle tarafında doğrulanmalıdır. `docs/frozen-model-specification.json` orijinal evaluator JSON yerine kullanılmaz. Runtime veri/DB ve geçmiş arşivler Oracle'da kalır. Mevcut servisleri durdurma; otomatik dağıtım henüz kurulmadı.
- Sıradaki adım: kaynak kodu GitHub'dan inceleyerek çalışma bağımlılıklarını ve güvenli raporlama/senkronizasyon yolunu tamamlamak; tekrar paket yükletme veya arşiv açma ancak somut ihtiyaç varsa. Dosya bütünlüğü, yürütme/işlem kurallarının tümünün doğrulandığı anlamına gelmez.

### Ana dal ve model davranış denetimi

- Doğrulanmış 57 dosya PR #1 ile main'e birleştirildi (merge a283a97c64dcb1402bd1e32d42fcd51a59362238). Bu yalnız kaynak snapshot'ıdır; Oracle'a dağıtım yapılmadı. Yedek dal korunuyor. Canlı bağımlılıklar ve otomatik senkronizasyon henüz doğrulanmadı. Salt okunur denetim raporları için issue #2 açıldı; henüz Oracle raporu alınmadı.
- 30 Kasım geçmiş/güncel kaynak farkı: phase16-flow-research.py satır 246–302, 365–395 geçmiş araştırmada aynı 1m mumda TP+STOP için st=3 (belirsiz), ALL_CLOSED ve NET dışında; phase73-execution.py advance ile ops/six_portfolios.py exit_bar güncel STOP önceliğini kullanır. Bu muhafazakâr fiyat varsayımıdır, fakat rapor kapsamı farklıdır. Geçmiş Phase50 champion için ambiguous=0; dört nihai modelin ayrı belirsiz sayısı henüz kanıtlanmadı; model özetindeki OTHER alanı ayrıştırılmamıştır. Sonraki geçmiş konuşma incelemesi (30 Kasım 17:08:49 UTC, 20:08:49 TSİ) güncel dört model için STOP önceliğinin açıkça onaylandığını gösterdi; bu onay geçerlidir. Eski replay raporlama ayrımı tek başına yeni hata değildir.
- BTC geçmiş tetikleyici 16 adet 1m kapanış, +%0.5, 5m kontrol; fill=(int(known)//60+1)*60, BTC_EARLY kapanış zamanı t, normal TP/SL t+60. Güncel aynı hareket eşiği, gerçek observed zamanından ceil((observed+5)/60)*60 ile ileri rezervasyon, BTC_EARLY dahil kapanış t+60. Bu gerçek zamanlı nedensellik/rezervasyon güvenliği için seçilmiş uygulama; geçmişle tam zaman paritesi yok. Sonuç, tekrar giriş kilidi ve risk hesaplarına olası etkisi doğrulanmalı. Ayrı bir kullanıcı onayı bulunmadı. Model/işlem motoru değişikliği yapılmadı; arşiv açılmadı. Önce farklılıkların gerçek etkisini ölç, sonra kullanıcı onayıyla karar ver.

### Önceki tamamlanmış çalışmalar — tekrar denetim başlatma

- Geçmiş konuşma ve çıktı kayıtları 30 Kasım için yeniden incelendi: Phase43–45 dört tarihsel model uyumu; Phase47 4736 değer + 512 eksik eşleşmesi, 984/984 karar (üç model; STOP7 teknik kaynak o aşamada bekliyordu); Phase52 ana giriş maskesi 273/273; Phase53 teknik özellik geri kazanımı; Phase54 giriş özellikleri; Phase70–73 gerçek zamanlı rezervasyon, sembol kilidi, BTC erken çıkışı, adaptif TP/STOP ve dört bağımsız sanal hesap. 17:09 UTC itibarıyla yürütme bağlı, TIMEOUT yok, gerçek emir yok; ölçüm dönemi başlamış, yeni araştırma/model değişikliği yapılmayacak. Daha sonra Matrix 2G, atomik kapanış 25/25 ve kalıcı preentry timer düzeltildi. İlk LSK kapanışında 4/4 hesap mutabakatı ve güncel 600/600 filtre uyumu mevcut.
- Tarihsel replay ile ileri testin gerçek zamanlı nedensellik/rezervasyon davranışı farklı olabilir. Kod farkını tek başına hata olarak etiketleme; daha önce kabul edilmiş yürütme tasarımını yeniden kurma. Aynı mum STOP önceliği 30 Kasım 17:08:49 UTC kararıyla onaylıdır; mevcut motoru değiştirme. BTC çıkışını da sırf tarihsel zaman kaydı farklı diye yeniden tasarlama. Öncelik mevcut dört modelin yeni gerçek sanal sonuçları ve somut hata kanıtıdır.
- Kullanıcı tekrar vurguladı: Oracle çalışan son sürümündeki önceki düzeltmeleri esas al; tamamlanmış testleri tekrarlama, arşiv açma veya model değiştirme. GitHub ana dalda kaynak snapshot mevcut; Oracle rapor bağlantısı henüz aktif değil, issue #2 hazır.

## GÜNCEL ÖNCELİK — dört modelin uçtan uca kural uyumu (önceki görev listelerinin yerine geçer)

- Kullanıcı son kaldığımız yeri açıkça belirtti: dört dondurulmuş modelin çalışma prensipleriyle Oracle'da yürüyen gerçek zamanlı SANAL testin birebir uyumunu doğrula. Performans kıyaslaması bu doğrulamadan sonra; yeni araştırma/optimizasyon yok.
- 30 Kasım 17:08:49 UTC (20:08:49 TSİ) geçmiş karar: dört sabit SHORT-only model, 500 USDT/model, 10x, %0.5 risk, %3 günlük zarar/%10 DD, aynı mum TP+STOP'ta STOP önceliği, TIMEOUT yok, coin kilidi, gerçek emir yok. Phase70–73 yürütme tasarımında S0, LOCK15/CHANDELIER kapalı, giriş/çıkış komisyonu %0.05, slip %0.02, funding dahil değil. Önceki 'STOP önceliği onayı bulunamadı' kaydı düzeltilmiştir. BTC ileri rezervasyonunu geçmiş replay'in ideal zamanlamasına zorla döndürme; onaylı gerçek zamanlı davranışı ve oluşan işlem kayıtlarını kontrol et.
- Tamamlanan testleri tekrar etme: Phase47 geçmiş gösterge/karar uyumu, Phase52 ana giriş maskesi, Phase53 teknik özellikler, Phase54 adaptif route, Phase70–73 kurulum/selftest, 600/600 güncel filtre kararları, 25/25 atomik kapanış düzeltmesi, ilk dört LSK zarar/bakiye mutabakatı. Kaynak aktarımı 57/57 ve PR #1 tamamlandı.
- Sıradaki eksik kanıt: son LSK kapanışının giriş mumu ve ilk seviye dokunuşu; gerçek sanal pozisyonların giriş fiyatı, temel HYBRID ve adaptif seviyeleri, miktar ve risk kuralları; gerçekleşen TP/STOP/BTC erken çıkışları ve bilanço mutabakatı. Onaylı aynı mum STOP kuralını test et, değiştirme. Hiçbir gerçekleşen örnek yoksa o kuralın gerçek veri doğrulaması bekliyor olarak raporlanır. Geçmiş sonuçlarla birebir başarı oranı beklentisi yok; aynı kuralların uygulanması beklenir.
- GitHub üzerinden kaynak ve denetim yönetimi; Oracle raporu için henüz doğrulanmış otomatik erişim yok. Issue #2 rapor alanı. Tekrarlı terminal kodu yerine kalıcı salt okunur raporlama bağlantısı hedeflenir. Mevcut Oracle motoru, veriler ve hesaplar değiştirilmez. Tam kural uyumu kanıtlanana kadar nihai onay verilmez.

### Kalan uçtan uca denetim aracı

- `tools/four_model_parity_audit.py` main'e eklendi, güncel commit 3141a78508b2de80867936f294fa1ced8989724d. Salt okunur SQLite snapshot, PostgreSQL read-only sorgular (8s statement/1s lock timeout, yük kontrolü, 16 sembol/saat, sorgu ve süre sınırı), kaynak hash kontrolü, 4 hesap/rezervasyon, kayıtlı context üzerinden bağımsız HYBRID/route/qty/komisyon/slippage, işlem anı bakiye ve sembol kilidi, ilk mum dokunuşu ve BTC rezervasyonu, PnL/hesap mutabakatı. Eksik mum/örnek durumları UNVERIFIED. Tam teknik indikatör tekrar hesabı değil. Canlı motoru import etmez, DB'ye yazmaz, servisleri değiştirmez. Selftest ve Oracle gerçek veri çalıştırması henüz yapılmadı; geçme sonucu bekleniyor. Raporlanan uyuşmazlıklar gözlem sırası veya eksik veri nedeniyle ayrıca incelenir.
- Önceki SSH deploy anahtarı başka depo için doğrulanmıştı; AetherFlow-One Oracle erişimi henüz kanıtlanmadı. Kullanıcı scripti GitHub'dan indirip Tabby SFTP ile /home/ubuntu/ altına koyarak tek komutla çalıştırabilir: cd /opt/aetherflow-one && python3 /home/ubuntu/four_model_parity_audit.py. Sonuç issue #2/sohbette incelenecek; otomatik rapor aktarımı henüz etkin değil. Başarı veya eksik kanıt olmadan nihai uyum onayı verme.

### Oracle uçtan uca paper denetim sonucu

- Kullanıcı Oracle'da four_model_parity_audit.py çalıştırdı; snapshot_epoch 1796073665.9896936. AUDIT_SELFTEST_PASS, 7/7 kaynak hash, 4 hesap, 9 sorgu, query_blocked=null, issues=[]; gerçek emir false, read_only true.
- 174 kapanmış model işlemi: ORIGINAL_STOP38 44, PRICE_ONLY 44, WITHOUT_UNVERIFIED_TECH 43, STOP7_FULL 43. Her modelde SIMULATION_ONLY, RESERVATION_AND_ADMISSION, NET_PNL, RISK_BUDGET, MARGIN_AND_SYMBOL_LOCK, REALIZED_RISK_LIMITS, ENTRY_GEOMETRY_QTY, FIRST_TOUCH tüm gerçekleşen kayıtlar için PASS. Hesap config ve bakiye mutabakatı 4/4. BTC rezervasyonu 170/170. UNVERIFIED/FAIL yok. Kaynak doğrulaması ve gerçekleşen örneklerin yürütme uyumu başarılı; bağımsız bütün gösterge hesapları tekrar edilmedi.
- Her model 1 SL, 14 BTC_EARLY_PROFIT; STOP38/PRICE_ONLY 29 BTC_EARLY_LOSS, diğer iki model 28. TP=0, açık=0 (bu snapshot'ta), aynı mum TP/STOP örneği raporlanmadı. Toplam 56 kârlı BTC çıkışı, 114 zararlı BTC çıkışı, 4 SL, 170 BTC erken çıkış; aynı piyasa fırsatları modeller arasında paylaşılabilir. Bu rapor net USDT/bakiye tutarlarını içermez; net performans hesaplamak için özet tutarlar gerekir.
- Tamamlanmış denetimleri tekrar etme. Gerçekleşen örnekler açısından uyum doğrulandı; TP ve aynı-mum iki seviye dokunuşunun gerçek veri örneği henüz yok, denetim aracının sentetik selftest'i başarılı. Günlük zarar/DD sınırında fiili ret örneği kanıtlanmadı. Nihai tüm senaryo uyumu iddia etme; yeni doğal örnekleri beklerken mevcut sonuçları analiz et. Funding mevcut kural gereği hariç. Model değişikliği yok. Oracle otomatik rapor aktarımı henüz aktif değil.

### İlk gerçekleşmiş paper performans özeti — 1 Aralık 2026 00:23:40 TSİ

- Kullanıcının salt okunur SQLite raporu, snapshot_epoch 1796073820.1887214. Dört modelde 500 USDT başlangıç, 10x, %0.5 risk. 174 kapanmış model kaydı, açık=0, TP=0, SL=4, BTC_EARLY_PROFIT=56, BTC_EARLY_LOSS=114. Dört model kayıtları bağımsız fırsatlar değildir. Net tutarlar bakiye ile yuvarlama toleransı içinde eşleşti.
- STOP7_FULL: 43 kapanan, bakiye 481.83014327903135, net -18.16985672096865, getiri -3.63397134%, BTC kar +8.27012978 (14), BTC zarar -24.54650611 (28), SL -1.89348039 (1), genel kar oranı 32.5581%, PF 0.312789.
- WITHOUT_UNVERIFIED_TECH: 43 kapanan, bakiye 481.9383759781761, net -18.06162402182389, getiri -3.61232480%, BTC kar +8.64844305 (14), BTC zarar -24.81658668 (28), SL -1.89348039 (1), genel kar oranı 32.5581%, PF 0.323790.
- PRICE_ONLY: 44 kapanan, bakiye 481.8458542992879, net -18.15414570071209, getiri -3.63082914%, BTC kar +8.64844305 (14), BTC zarar -24.90910836 (29), SL -1.89348039 (1), genel kar oranı 31.8182%, PF 0.322672.
- ORIGINAL_STOP38: 44 kapanan, bakiye 481.8826169013014, net -18.11738309869861, getiri -3.62347662%, BTC kar +8.64844305 (14), BTC zarar -24.87234575 (29), SL -1.89348039 (1), genel kar oranı 31.8182%, PF 0.323115.
- 170/174 BTC erken çıkış, yaklaşık %89.5 gerçekleşmiş net zarar BTC kategorisinde. Bu, korumanın zarara neden olduğunu kanıtlamaz; karşı olgusal doğal TP/SL sonuçları henüz bilinmiyor. Model üstünlüğü çıkarmak için örneklem yetersiz (en iyi/en kötü fark 0.10823270 USDT). Toplam başlangıç bakiyesine göre düşüş %3.61–3.63; %3 günlük limit gerçekleşmiş günlük PnL üzerinden YENİ giriş engeli, mevcut açık pozisyonları kapatmaz ve UTC gün bazlıdır; bu rapor günlük ret olaylarını göstermediği için ihlal iddia etme. Günlük limit kanıtı sonraki doğal aday/ret olayında incelenecek. Güncel motoru, eşikleri, BTC korumasını değiştirme; arşivleri açma. Otomatik raporlama henüz aktif değil.

### Kalan kaynak → sinyal eşdeğerliği (kullanıcının nihai doğrulama talebi)

- 1 Aralık: önceki kanıtlar yeniden değerlendirildi, tekrar çalıştırılmadı: Phase47 4736+512, Phase48 265/265 adaptif geometri; Phase52 geçmiş 273/273 ledger maskesi; Phase68 optimize OKX sorgusu 18077 satır fark sıfır (önceki rapor); Binance primary/OKX confirmation evreni önceki karar. Güncel 600/600 filtre ve 174/174 işlem, 170/170 BTC rezervasyon uyumu korunuyor. Sabit 500 geçmiş araştırma ile güncel min(bakiye,500), portföy margin/daily/DD ve nedensel BTC rezervasyonu farklı yürütme koşullarıdır. Bunları onaysız değiştirme.
- Kaynak incelemesi Phase55 5m parquet receipt_verified=false, Phase71 chop/context güncel cache'den hesaplanıyor; Phase70 raw 1m/rollup as-of-cut ve giriş sinyali ayrı. Native Rinng agent 1h girdisi ve tarihsel receipt/ham trade dedup kanıtı eksik; aynı sonuç garantisi yok. Eksik anchor/CVD politikası onaylı, veri kapsamı ölçülür.
- `tools/model_source_parity_audit.py` eklendi; source hash gate, kayıtlı güncel scan/preentry/decision lineage, teknik hesapları, CHOP/15m ATR bağlamı, basis aritmetiği, parent, fiyat/CVD as-of-cut tekrar hesaplama, giriş/acceleration ve missing coverage. Read-only, 60 batch/150s yaklaşık zaman sınırı; Oracle gerçek veri testi henüz yapılmadı. Eksik kayıt ve süre sınırını UNVERIFIED olarak ayır. Native Rinng 1h/agent replay ve tüm kaydedilmemiş fırsatlar kanıtlanmış sayılmaz. Script eski tarihsel arşivleri açmaz. Bu araç GitHub'da hazır; Oracle SSH/otomatik rapor erişimi yok. Bir kez Tabby SFTP ile /home/ubuntu/ yükle ve `/opt/aetherflow-one/environments/rinng/bin/python /home/ubuntu/model_source_parity_audit.py` komutunu çalışma kökünden çalıştır. Nihai onay rapor gelmeden verilmez. Önceki 174 işlem denetimini tekrar çalıştırma. Performans neden analizi kural uyumu tamamlandıktan sonra.

### Kaynak → sinyal denetimi v1 sonucu (1 Aralık, yaklaşık 00:35 TSİ)

- Oracle raporu: 892 karar, 223 farklı fırsat, 174 trade, 223/223 lineage, 17/17 scan hash/time/model hash/catalog/candidate selection, 10/10 kaynak hash, 669/669 ortak model input, 155/155 teknik/CHOP/HYBRID context/parent, 223/223 snapshot-to-decision ve signal time window. Basis aritmetik 66/66 mevcut örnekte, 89/155 kaynak doğrulanamadı. Price/flow 41/155 PASS, 114 UNVERIFIED; entry signal ve acceleration 55/223 PASS, kalan 168 için tam kanıt yok (entry 4 açık UNVERIFIED, diğer 164 sayılmamış). 60 batch sınırına ulaşıldı; issues=[] yalnız kontrol edilen kapsam için. Tam uyum iddia etme.
- 223 fırsatın parent eksikleri: Spot-Futures Basis 124 (496 model satırı), OKX Agent Momentum 134 (536 satır). STOP7 ve WITHOUT modellerinde OKX CVD5 134/223 eksik, Binance CVD60 61/223, REL BTC15 32/223, CVD_CHANGE15 21/223; STOP7 CVD_CHANGE30 21/223. Eksik politika önceden onaylı, performans etkisi kanıtlanmadı.
- ENTRY_CANDIDATE STOP7/WITHOUT/PRICE/ORIGINAL sırasıyla 147/150/164/172; FILTER_REJECT 25/22/8/0; PARENT_REJECT her model 51. SIMULATED_FILLED 43/43/44/44. DAILY_LOSS_LIMIT 20/22/22/22=86 fiili ret kaydı; stop above 3% 30/30/40/42; symbol locked 30/31/32/36. Ret sebebinin kaydı mevcut; her ret anındaki bağımsız hesap ayrıca kanıtlanmış değil.
- Yalnız eksik raw price/flow, entry/acceleration ve güncel 892 kararın durum denetimi için `tools/model_source_parity_finish.py` oluşturuldu (8008b0c1808142ad34102972f5abb0dfbc90792c). Tarama cut başına 12 sembollük toplu sorgu ile mumları her özgün deadline'a göre keser, tekrar eden tek fırsat sorgularını kaldırır. Önceki çıktı denetlenmiş ID listesini içermediği için ilk 223 fırsat due/key sıralamasıyla yeniden oluşturulur; raw/entry kontrollerinde zorunlu kısmi örtüşme vardır. Teknik/CHOP/HYBRID ve 174 işlem testini tekrar etmez. 80 batch/240s sınırı, eksik veri ve coverage açık raporlanır. Oracle çalıştırması henüz yok; source drift gate. Rinng native agent/1h girdisi, tarihsel receipt/dedup ve kaydedilmemiş fırsatlar bu araçla kanıtlanmaz. Kullanıcı Tabby SFTP /home/ubuntu/ altına scripti koyup `cd /opt/aetherflow-one && environments/rinng/bin/python /home/ubuntu/model_source_parity_finish.py` çalıştırabilir. Model değişikliği, geçmiş arşiv açma, DB yazma, gerçek emir yok.
