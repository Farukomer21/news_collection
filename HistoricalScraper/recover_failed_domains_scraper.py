"""
KURTARMA KAZIYICISI (Recovery Scraper)
=======================================
historical_1year_scraper.py çalıştırıldığında 0 haber döndüren domainleri
kurtarmak için yazılmıştır.

ÖNEMLİ: Bu dosya SADECE 0 çeken domainleri tarar. Başarılı domainlere
(sabah.com.tr, bloomberght.com, fvw.de, milliyet.com.tr, turizmajansi.com vb.)
hiç dokunmaz ve çıktıyı ayrı dosyalara yazar:
    dataset_recovery_part1.json / dataset_recovery_part2.json
Böylece iki veri seti birbirine karışmaz; sonradan istenirse birleştirilir.

TEŞHİS (neden 0 geldi?)
-----------------------
0 çeken 26 domainin 23'ünde Google News RSS sorgusu ASLINDA haber döndürüyor
(domain başına 100 sonuç). Yani sorun sorguda değil, metin çıkarma aşamasında:
sitelerin çoğu Colab'ın veri merkezi IP'sini engelliyor (403 / 401 / Cloudflare /
DDoS-Guard). Orijinal scriptte `trafilatura.fetch_url` None dönüyor, hata
`except Exception: pass` ile yutuluyor ve `len(full_text) > 100` filtresi
haberi eliyor -> domain 0 haberle kapanıyor.

3 domain ise gerçekten Google News indeksinde yok (RSS 0 sonuç):
    - gmdergi.com        -> gmdergi.com.tr de dahil hiçbir varyantı indekste yok
    - travelone.de       -> indekste yok
    - news.foreks.com    -> alt alan adı indekste yok; ANA alan (foreks.com) var,
                            bu yüzden sorgu foreks.com'a yönlendirildi.

ÇÖZÜM
-----
1) Çok katmanlı metin çıkarma zinciri (biri engellenirse diğeri devreye girer):
       trafilatura -> gerçekçi tarayıcı başlıklı requests oturumu
       -> Playwright (gerçek Chromium) -> Wayback Machine arşivi
       -> r.jina.ai (yalnızca API anahtarı verilirse)
   Playwright katmanı, JavaScript ile render edilen ve Cloudflare koruması olan
   siteler için şart: trvlcounter.de, tr.investing.com ve interfax-russia.ru
   requests ile 200 döndürüp BOŞ gövde veriyor, Chromium ile açılıyor.
2) Aday havuzu > hedef sayı: orijinal script ayda ilk 4 RSS sonucunu alıp
   sonra filtreliyordu, dolayısıyla her başarısızlık doğrudan kayıptı. Burada
   ayda 12 aday denenip ilk 4 BAŞARILI haber alınır.
3) Google News link çözücüsü için yeniden deneme.
4) Haber olmayan sayfalar (PDF eki, borsa kotasyonu, "sayfa bulunamadı") elenir.
5) Her başarısızlığın sebebi tek tek loglanır ve rapor dosyasına yazılır.

Colab kurulumu:
    !pip install -r requirements.txt
    !pip install playwright && playwright install chromium && playwright install-deps chromium

Kullanım:
    python HistoricalScraper/recover_failed_domains_scraper.py
    python HistoricalScraper/recover_failed_domains_scraper.py --per-month 4 --workers 5
    python HistoricalScraper/recover_failed_domains_scraper.py --no-playwright   # hızlı ama daha az kurtarma
"""

import os
import re
import json
import time
import argparse
import threading
import urllib.parse
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
from typing import List, Dict, Any, Optional, Tuple

import requests
from bs4 import BeautifulSoup
from googlenewsdecoder import new_decoderv1
import trafilatura

# ----------------------------------------------------------------------------
# SADECE 0 HABER ÇEKEN DOMAINLER
# (historical_1year_scraper.py çıktısındaki "toplam 0 benzersiz haber" satırları)
# Başarılı domainler bilinçli olarak BU LİSTEYE ALINMAMIŞTIR.
# "query_domain" verilmişse Google News'e o hostname ile sorulur.
# ----------------------------------------------------------------------------
FAILED_DOMAINS_BY_CATEGORY = {
    "turkey_tourism": {
        "country": "Turkey", "category_type": "Tourism",
        "lang": "tr", "gl": "TR", "ceid": "TR:tr",
        "domains": [
            {"domain": "gmdergi.com", "note": "Google News indeksinde yok"},
            {"domain": "tourismtoday.net"},
            {"domain": "turizmaktuel.com"},
            {"domain": "turizmekonomi.com"},
            {"domain": "turizminsesi.com"},
            {"domain": "turizmdosyasi.com"},
        ],
    },
    "turkey_economy": {
        "country": "Turkey", "category_type": "Economy",
        "lang": "tr", "gl": "TR", "ceid": "TR:tr",
        "domains": [
            {"domain": "ekonomim.com"},
            # news.foreks.com indekste yok; ana alan adı üzerinden sorgulanıyor.
            # Ancak foreks.com sonuçları da haber değil: KAP bildirimi PDF'leri ve
            # hisse kotasyon sayfaları. Yine de denenir, çıkmazsa raporda görünür.
            {"domain": "news.foreks.com", "query_domain": "foreks.com",
             "note": "alt alan adı indekste yok; ana alan adı haber yerine PDF/kotasyon sayfası döndürüyor"},
            {"domain": "paraanaliz.com"},
            {"domain": "tr.investing.com"},
        ],
    },
    "germany_tourism": {
        "country": "Germany", "category_type": "Tourism",
        "lang": "de", "gl": "DE", "ceid": "DE:de",
        "domains": [
            {"domain": "travelone.de", "note": "Google News indeksinde yok"},
            {"domain": "trvlcounter.de"},
        ],
    },
    "germany_economy": {
        "country": "Germany", "category_type": "Economy",
        "lang": "de", "gl": "DE", "ceid": "DE:de",
        "domains": [
            {"domain": "manager-magazin.de"},
        ],
    },
    "russia_tourism": {
        "country": "Russia", "category_type": "Tourism",
        "lang": "ru", "gl": "RU", "ceid": "RU:ru",
        "domains": [
            {"domain": "atorus.ru"},
            {"domain": "tourdom.ru"},
            {"domain": "profi.travel"},
            {"domain": "ratanews.ru"},
            {"domain": "trn-news.ru"},
            {"domain": "interfax-russia.ru"},
        ],
    },
    "russia_economy": {
        "country": "Russia", "category_type": "Economy",
        "lang": "ru", "gl": "RU", "ceid": "RU:ru",
        "domains": [
            {"domain": "rbc.ru"},
            {"domain": "kommersant.ru"},
            {"domain": "vedomosti.ru"},
            {"domain": "forbes.ru"},
            {"domain": "finmarket.ru"},
            {"domain": "interfax.ru"},
        ],
    },
}

# Haber olmayan sayfalar (borsa kotasyonu, fon sayfası, PDF eki, foto galeri...).
# manager-magazin.de'nin RSS'i ağırlıklı olarak boersen.* türev sayfaları,
# foreks.com'unki ise KAP bildirimi PDF'leri döndürüyor; ikisi de etiketleme için değersiz.
EXCLUDE_URL_PATTERNS = [
    r"/derivate/", r"/fonds/", r"/zertifikate/", r"/aktien/kurs",
    r"/sembol-detay/", r"news-files\.", r"\.pdf($|\?)",
    r"/foto-galeri/", r"/galeri/", r"/arsiv$", r"/tag/", r"/etiket/",
]

# Uzunluk eşiğini geçen ama içerik olarak "sayfa yok / arama" olan yanıtlar.
# (ör. interfax-russia.ru silinmiş haberlerde arama sayfası döndürüyor)
NOT_FOUND_PATTERNS = [
    r"воспользоваться поиском по материалам сайта",
    r"страница не найдена", r"404 not found", r"sayfa bulunamad",
    r"seite nicht gefunden", r"access denied", r"just a moment",
    r"enable javascript", r"bitte aktivieren sie javascript",
]

MIN_TEXT_LENGTH = 100          # orijinal scriptle aynı eşik (tutarlılık için)
DEFAULT_PER_MONTH = 4          # ayda kaç BAŞARILI haber hedefleniyor
CANDIDATE_MULTIPLIER = 3       # hedefin kaç katı aday denenecek (4 -> 12 aday)

# ---- ZAMAN SINIRLARI -------------------------------------------------------
# Açılmayan bir sayfa için sonsuza kadar beklenmemeli. Tek bir haberin TÜM
# katmanlarda harcayabileceği toplam süre bu bütçeyle sınırlı: bütçe dolduysa
# kalan katmanlar hiç denenmez, haber atlanır ve sıradaki adaya geçilir.
# Bu sınır olmadan tek bir ölü bağlantı ~3 dakika yiyebiliyordu (üstelik
# Playwright katmanı sıraya girdiği için bu gecikme diğer haberleri de bekletir).
ARTICLE_BUDGET_SECONDS = 60.0
TRAFILATURA_TIMEOUT = 15       # saniye
REQUESTS_TIMEOUT = 15
PLAYWRIGHT_GOTO_TIMEOUT = 25000   # milisaniye
PLAYWRIGHT_SETTLE_MS = 3000
WAYBACK_TIMEOUT = 12

# trafilatura'nın kendi indiricisi varsayılanda 30 sn bekliyor; kısaltıyoruz.
try:
    from trafilatura.settings import use_config
    _TRAF_CONFIG = use_config()
    _TRAF_CONFIG.set("DEFAULT", "DOWNLOAD_TIMEOUT", str(TRAFILATURA_TIMEOUT))
except Exception:      # sürüm farkı olursa varsayılanla devam
    _TRAF_CONFIG = None

ACCEPT_LANGUAGE = {
    "tr": "tr-TR,tr;q=0.9,en-US;q=0.6,en;q=0.4",
    "de": "de-DE,de;q=0.9,en-US;q=0.6,en;q=0.4",
    "ru": "ru-RU,ru;q=0.9,en-US;q=0.6,en;q=0.4",
}

_print_lock = threading.Lock()
_jina_lock = threading.Lock()
_jina_last_call = [0.0]
_wayback_blocked_until = [0.0]   # 429 sonrası arşiv katmanını geçici olarak susturur

# Playwright'in sync API'si tek thread'e bağlıdır: tarayıcıyı bir thread'de açıp
# başka bir thread'den kullanmak hata verir. Bu yüzden tüm Playwright işleri
# tek işçili ayrı bir executor'a gönderilir (hep aynı thread => hep geçerli).
_pw_state: Dict[str, Any] = {"started": False, "pw": None, "browser": None}
_pw_executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="playwright")

# ---- GOOGLE LİNK ÇÖZÜCÜ HIZ KONTROLÜ ---------------------------------------
# new_decoderv1 her çağrıda Google'a istek atıyor. Çok hızlı çağrılırsa Google
# IP'yi geçici olarak kısıtlıyor ve o andan sonra TÜM linkler çözülemiyor.
# (2026-08-03'teki turda tam olarak bu oldu: 890 haberden sonra kalan 35 domain
#  sırf bu yüzden sıfır çekti.) Bu yüzden çözücü global olarak yavaşlatılıyor
#  ve arka arkaya hata gelirse tüm thread'ler birlikte duraklatılıyor.
DECODE_MIN_INTERVAL = [0.35]   # iki çözme arası minimum saniye (global, ayarlanabilir)


def set_decode_interval(seconds: float) -> None:
    """Çözme hızını dışarıdan ayarlar (--decode-interval)."""
    DECODE_MIN_INTERVAL[0] = max(0.0, seconds)
# Engellenmede TEK SEFER 30 sn beklenir. Engel devam ediyorsa artık beklenmez:
# haberler hızlıca başarısız olur, domain terk edilir, ara kayıt yazılır ve
# sıradaki domaine geçilir. Böylece tur takılıp kalmaz, nerede kalındığı diske
# işlenir ve yeni bir oturumda kaldığı yerden devam edilir.
DECODE_BACKOFF_SECONDS = 30
DECODE_PAUSE_AFTER = 15        # kaç üst üste hatadan sonra bir kez beklensin

_decode_lock = threading.Lock()
_decode_last = [0.0]
_decode_fail_streak = [0]
_decode_pause_until = [0.0]
_decode_blocked_since = [0.0]   # kesintisiz hata serisinin başlangıç zamanı
_decode_paused_once = [False]   # bu engel döneminde 30 sn beklendi mi

# Kısıtlama kalıcıysa saatlerce boşuna dönmenin anlamı yok: bu süre boyunca
# HİÇ link çözülemezse tur, o ana kadar toplananları kaydedip durur.
DECODE_GIVE_UP_AFTER_SECONDS = 15 * 60


class DecoderBlockedError(RuntimeError):
    """Google link çözücüsü uzun süre kesintisiz engellendiğinde fırlatılır."""


def log(msg: str) -> None:
    with _print_lock:
        print(msg, flush=True)


def browser_headers(lang: str) -> Dict[str, str]:
    """Veri merkezi IP'lerinde bot filtrelerini tetiklememek için tam tarayıcı başlıkları."""
    return {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": ACCEPT_LANGUAGE.get(lang, "en-US,en;q=0.9"),
        "Accept-Encoding": "gzip, deflate, br",
        "Referer": "https://news.google.com/",
        "Upgrade-Insecure-Requests": "1",
        "Sec-Fetch-Dest": "document",
        "Sec-Fetch-Mode": "navigate",
        "Sec-Fetch-Site": "cross-site",
        "Sec-Fetch-User": "?1",
        "Cache-Control": "max-age=0",
        "Connection": "keep-alive",
    }


def extract_text(html: str) -> str:
    if not html:
        return ""
    try:
        return trafilatura.extract(html, include_comments=False, include_tables=False) or ""
    except Exception:
        return ""


def decode_google_link(google_link: str) -> Optional[str]:
    """
    Google News yönlendirme linkini gerçek URL'ye çevirir.

    Global hız kontrolü uygular: tüm thread'ler aynı sayacı paylaşır, iki çözme
    arasında en az DECODE_MIN_INTERVAL saniye bırakılır. Üst üste hata gelirse
    (= Google kısıtlaması) tüm thread'ler birlikte duraklatılır ve tekrar
    denenir; başarısız domaini terk etmek yerine BEKLEMEK doğru davranıştır.
    """
    for attempt in range(3):
        # Global sıra: hem hız sınırı hem de aktif duraklama burada beklenir.
        with _decode_lock:
            now = time.time()
            wait = max(_decode_pause_until[0] - now,
                       _decode_last[0] + DECODE_MIN_INTERVAL[0] - now)
            if wait > 0:
                time.sleep(wait)
            _decode_last[0] = time.time()

        try:
            res = new_decoderv1(google_link)
            if res and res.get("status") and res.get("decoded_url"):
                with _decode_lock:
                    _decode_fail_streak[0] = 0
                    _decode_blocked_since[0] = 0.0
                    _decode_paused_once[0] = False
                return res["decoded_url"]
        except Exception:
            pass

        with _decode_lock:
            _decode_fail_streak[0] += 1
            streak = _decode_fail_streak[0]
            if _decode_blocked_since[0] == 0.0:
                _decode_blocked_since[0] = time.time()
            blocked_for = time.time() - _decode_blocked_since[0]

            # Kesintisiz engelleme çok uzun sürdüyse turu sonlandır: boşuna
            # saatlerce dönmektense toplananı kaydedip çıkmak daha iyi.
            if blocked_for > DECODE_GIVE_UP_AFTER_SECONDS:
                raise DecoderBlockedError(
                    f"Google link çözücüsü {int(blocked_for / 60)} dakikadır kesintisiz "
                    f"engelliyor ({streak} hata). Tur durduruluyor; toplananlar kaydedildi. "
                    f"Bir süre sonra (veya farklı bir Colab oturumunda) tekrar "
                    f"çalıştırın, kaldığı yerden devam eder."
                )

            # TEK SEFERLİK bekleme: geçici bir kısıtlamaysa 30 sn'de açılır.
            # Açılmazsa bir daha beklenmez; haberler hızlıca başarısız olur,
            # domain terk edilir, ara kayıt yazılır ve sıradakine geçilir.
            if streak >= DECODE_PAUSE_AFTER and not _decode_paused_once[0]:
                _decode_paused_once[0] = True
                _decode_pause_until[0] = time.time() + DECODE_BACKOFF_SECONDS
                log(f"⏸️  Google link çözücü kısıtlıyor ({streak} üst üste hata). "
                    f"{DECODE_BACKOFF_SECONDS} sn bekleniyor; açılmazsa domainler "
                    f"atlanıp ara kayıtla devam edilecek.")
    return None


def is_valid_text(text: str) -> bool:
    """Uzunluk eşiği + 'sayfa bulunamadı / bot kontrolü' şablonlarının elenmesi."""
    if len(text) <= MIN_TEXT_LENGTH:
        return False
    head = text[:600].lower()
    return not any(re.search(p, head) for p in NOT_FOUND_PATTERNS)


def _get_playwright_browser():
    """Tek seferlik Chromium başlatır. SADECE _pw_executor thread'inden çağrılmalı."""
    if _pw_state["started"]:
        return _pw_state["browser"]
    _pw_state["started"] = True
    try:
        from playwright.sync_api import sync_playwright
        pw = sync_playwright().start()
        browser = pw.chromium.launch(
            headless=True,
            args=["--no-sandbox", "--disable-dev-shm-usage",
                  "--disable-blink-features=AutomationControlled"],
        )
        _pw_state["pw"], _pw_state["browser"] = pw, browser
        log("🎭 Playwright/Chromium katmanı aktif.")
    except Exception as e:
        log(f"⚠️  Playwright kullanılamıyor ({type(e).__name__}). JS ile render edilen "
            f"siteler kurtarılamayabilir. Kurulum: "
            f"pip install playwright && playwright install chromium")
        _pw_state["browser"] = None
    return _pw_state["browser"]


def _render_page(url: str, lang: str) -> str:
    """Sayfayı gerçek Chromium ile açıp metnini çıkarır. Yalnızca _pw_executor thread'inde koşar."""
    browser = _get_playwright_browser()
    if browser is None:
        return ""
    ctx = page = None
    try:
        ctx = browser.new_context(
            locale={"tr": "tr-TR", "de": "de-DE", "ru": "ru-RU"}.get(lang, "en-US"),
            user_agent=browser_headers(lang)["User-Agent"],
            extra_http_headers={"Accept-Language": ACCEPT_LANGUAGE.get(lang, "en-US,en;q=0.9")},
        )
        page = ctx.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=PLAYWRIGHT_GOTO_TIMEOUT)
        page.wait_for_timeout(PLAYWRIGHT_SETTLE_MS)  # JS / Cloudflare kontrolünün tamamlanması
        return extract_text(page.content())
    except Exception:
        return ""
    finally:
        for obj in (page, ctx):
            try:
                if obj:
                    obj.close()
            except Exception:
                pass


def _shutdown_playwright() -> None:
    try:
        if _pw_state.get("browser"):
            _pw_state["browser"].close()
        if _pw_state.get("pw"):
            _pw_state["pw"].stop()
    except Exception:
        pass


def close_playwright() -> None:
    """Tarayıcıyı sahibi olan thread üzerinden kapatır."""
    try:
        if _pw_state["started"]:
            _pw_executor.submit(_shutdown_playwright).result(timeout=30)
    except Exception:
        pass
    _pw_executor.shutdown(wait=False)


class TextFetcher:
    """
    Bir makale metnini sırayla 5 yöntemle almayı dener; ilki tutan kazanır.
    """

    def __init__(self, lang: str, use_playwright: bool = True, jina_key: Optional[str] = None):
        self.lang = lang
        self.use_playwright = use_playwright
        self.jina_key = jina_key
        self.session = requests.Session()
        self.session.headers.update(browser_headers(lang))

    # 1) trafilatura'nın kendi indiricisi
    def _via_trafilatura(self, url: str) -> Tuple[str, str]:
        try:
            if _TRAF_CONFIG is not None:
                downloaded = trafilatura.fetch_url(url, config=_TRAF_CONFIG)
            else:
                downloaded = trafilatura.fetch_url(url)
            return extract_text(downloaded), "trafilatura"
        except Exception:
            return "", "trafilatura"

    # 2) tarayıcı başlıklı requests oturumu (yeniden denemeli)
    def _via_requests(self, url: str, remaining: Optional[float] = None) -> Tuple[str, str, Optional[int]]:
        status = None
        deadline = time.time() + remaining if remaining is not None else None
        for attempt in range(2):
            # Kalan bütçe ikinci bir denemeye yetmiyorsa tekrar deneme.
            timeout = REQUESTS_TIMEOUT
            if deadline is not None:
                left = deadline - time.time()
                if left <= 1:
                    break
                timeout = min(REQUESTS_TIMEOUT, left)
            try:
                r = self.session.get(url, timeout=timeout, allow_redirects=True)
                status = r.status_code
                if r.status_code == 200:
                    r.encoding = r.apparent_encoding or r.encoding
                    return extract_text(r.text), "requests", status
                if r.status_code in (429, 503):
                    time.sleep(2)
                    continue
                return "", "requests", status
            except Exception:
                time.sleep(0.5)
        return "", "requests", status

    # 3) Gerçek Chromium - JS ile render edilen ve Cloudflare korumalı siteler için.
    #    İş, tarayıcının sahibi olan tek thread'e devredilir; çağıran burada bekler,
    #    yani bu katman doğal olarak serileşir (son çare olduğu için sorun değil).
    def _via_playwright(self, url: str, remaining: float) -> str:
        if not self.use_playwright:
            return ""
        try:
            # Bekleme süresi kalan bütçeyle sınırlı: sıradaki haberleri bekletmesin.
            return _pw_executor.submit(_render_page, url, self.lang).result(
                timeout=max(5.0, remaining))
        except Exception:
            return ""

    # 4) Wayback Machine arşivi - istek arşiv sunucusundan gider, IP engelini aşar.
    #    Arşiv agresif hız sınırı uyguluyor (429), o yüzden en iyi çaba katmanı.
    def _via_wayback(self, url: str) -> str:
        if time.time() < _wayback_blocked_until[0]:
            return ""
        try:
            api = "https://archive.org/wayback/available?url=" + urllib.parse.quote(url, safe="")
            r = self.session.get(api, timeout=WAYBACK_TIMEOUT)
            if r.status_code in (429, 503):
                _wayback_blocked_until[0] = time.time() + 300   # 5 dk boyunca deneme
                return ""
            if r.status_code != 200 or "json" not in r.headers.get("Content-Type", ""):
                return ""
            snap = (r.json().get("archived_snapshots") or {}).get("closest") or {}
            if not snap.get("available") or not snap.get("url"):
                return ""
            # "id_" eki: arşivin kendi banner/JS enjeksiyonu olmadan ham sayfa
            snap_url = re.sub(r"/web/(\d+)/", r"/web/\1id_/", snap["url"], count=1)
            r2 = self.session.get(snap_url, timeout=WAYBACK_TIMEOUT * 2)
            if r2.status_code != 200:
                return ""
            r2.encoding = r2.apparent_encoding or r2.encoding
            return extract_text(r2.text)
        except Exception:
            return ""

    # 5) r.jina.ai okuyucu proxy'si.
    #    NOT: anahtarsız erişim artık Cloudflare ile kapatılmış durumda (403),
    #    bu yüzden yalnızca --jina-key / JINA_API_KEY verildiğinde denenir.
    def _via_jina(self, url: str) -> str:
        if not self.jina_key:
            return ""
        try:
            with _jina_lock:                       # anahtarla bile dakikalık limit var
                delta = time.time() - _jina_last_call[0]
                if delta < 1.5:
                    time.sleep(1.5 - delta)
                _jina_last_call[0] = time.time()
            r = requests.get(
                "https://r.jina.ai/" + url,
                headers={"Authorization": f"Bearer {self.jina_key}",
                         "User-Agent": browser_headers(self.lang)["User-Agent"],
                         "X-Return-Format": "text"},
                timeout=45,
            )
            if r.status_code == 200:
                # baştaki meta bloğu ("Title: ... URL Source: ...") atılıyor
                return re.sub(r"^(Title|URL Source|Published Time|Markdown Content):.*$",
                              "", r.text, flags=re.MULTILINE).strip()
        except Exception:
            pass
        return ""

    def fetch(self, url: str, budget: float = ARTICLE_BUDGET_SECONDS) -> Tuple[str, str, str]:
        """
        (metin, kullanılan_yöntem, hata_sebebi) döndürür.

        Toplam `budget` saniyelik zaman sınırı vardır: her katmandan önce kalan
        süreye bakılır, süre bittiyse kalan katmanlar denenmeden haber atlanır.
        Böylece açılmayan tek bir site turu kilitleyemez.
        """
        deadline = time.time() + budget
        left = lambda: deadline - time.time()

        text, _ = self._via_trafilatura(url)
        if is_valid_text(text):
            return text, "trafilatura", ""

        status = None
        if left() > 5:
            text, _, status = self._via_requests(url, remaining=left())
            if is_valid_text(text):
                return text, "requests", ""

        if left() > 5:
            text = self._via_playwright(url, left())
            if is_valid_text(text):
                return text, "playwright", ""

        if left() > 5:
            text = self._via_wayback(url)
            if is_valid_text(text):
                return text, "wayback", ""

        if left() > 5:
            text = self._via_jina(url)
            if is_valid_text(text):
                return text, "jina", ""

        if left() <= 5:
            return "", "", "sure_asimi"
        reason = f"tum_yontemler_basarisiz(http={status})" if status else "tum_yontemler_basarisiz"
        return "", "", reason


class RecoveryScraper:

    def __init__(self, per_month: int, workers: int, months: int,
                 use_playwright: bool, jina_key: Optional[str]):
        self.per_month = per_month
        self.workers = workers
        self.months = months
        self.use_playwright = use_playwright
        self.jina_key = jina_key
        self.rss_session = requests.Session()
        self.rss_session.headers.update(browser_headers("tr"))

    @staticmethod
    def get_monthly_ranges(num_months: int = 12) -> List[Tuple[str, str]]:
        """Orijinal scriptteki tarih dilimleme mantığının aynısı."""
        now = datetime.now()
        year, month = now.year, now.month
        ranges = []
        for i in range(num_months - 1, -1, -1):
            m, y = month - i, year
            while m <= 0:
                m += 12
                y -= 1
            start_str = f"{y:04d}-{m:02d}-01"
            next_m, next_y = m + 1, y
            if next_m > 12:
                next_m, next_y = 1, next_y + 1
            end_str = f"{next_y:04d}-{next_m:02d}-01"
            if i == 0:
                end_str = now.strftime("%Y-%m-%d")
            ranges.append((start_str, end_str))
        return ranges

    def rss_items(self, query_domain: str, start: str, end: str,
                  lang: str, gl: str, ceid: str) -> List[Dict[str, str]]:
        q = urllib.parse.quote(f"site:{query_domain} after:{start} before:{end}")
        url = f"https://news.google.com/rss/search?q={q}&hl={lang}&gl={gl}&ceid={ceid}"
        for attempt in range(3):
            try:
                r = self.rss_session.get(url, timeout=20)
                if r.status_code == 200:
                    soup = BeautifulSoup(r.text, "xml")
                    out = []
                    for it in soup.find_all("item"):
                        out.append({
                            "title": it.find("title").text if it.find("title") else "Başlık Yok",
                            "pub_date": it.find("pubDate").text if it.find("pubDate") else "",
                            "google_link": it.find("link").text if it.find("link") else "",
                        })
                    return out
                time.sleep(2 + attempt * 2)
            except Exception:
                time.sleep(2)
        return []

    @staticmethod
    def decode_link(google_link: str) -> Optional[str]:
        return decode_google_link(google_link)

    @staticmethod
    def is_excluded(url: str) -> bool:
        return any(re.search(p, url) for p in EXCLUDE_URL_PATTERNS)

    def process_candidate(self, cand: Dict[str, str], fetcher: TextFetcher,
                          domain: str, meta: Dict[str, str]) -> Optional[Dict[str, Any]]:
        real_url = self.decode_link(cand["google_link"])
        if not real_url:
            return {"_fail": "link_cozulemedi", "_url": cand["google_link"]}
        if self.is_excluded(real_url):
            return {"_fail": "haber_disi_sayfa", "_url": real_url}

        text, method, reason = fetcher.fetch(real_url)
        if not text:
            return {"_fail": reason, "_url": real_url}

        return {
            "domain": domain,
            "title": cand["title"],
            "google_link": cand["google_link"],
            "url": real_url,
            "pub_date": cand["pub_date"],
            "full_text_length": len(text),
            "full_text": text,
            "country": meta["country"],
            "category_group": meta["category_type"],
            "fetch_method": method,          # hangi katman kurtardı (trafilatura/requests/wayback/jina)
            "recovered": True,               # bu haberin kurtarma turundan geldiğini işaretler
        }

    def collect(self) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        ranges = self.get_monthly_ranges(self.months)
        log(f"📅 Tarih aralığı: {ranges[0][0]} - {ranges[-1][1]} ({self.months} aylık dilim)")

        total_domains = sum(len(c["domains"]) for c in FAILED_DOMAINS_BY_CATEGORY.values())
        log(f"🎯 Hedef: SADECE 0 haber çeken {total_domains} domain "
            f"(başarılı domainlere dokunulmuyor)\n")

        seen_urls = set()
        all_articles: List[Dict[str, Any]] = []
        report: List[Dict[str, Any]] = []
        idx = 0

        for cat_name, config in FAILED_DOMAINS_BY_CATEGORY.items():
            log("\n==========================================")
            log(f"🌐 Kategori: {cat_name.upper()} ({len(config['domains'])} Domain)")
            log("==========================================")

            for entry in config["domains"]:
                idx += 1
                domain = entry["domain"]
                query_domain = entry.get("query_domain", domain)
                note = entry.get("note", "")
                label = domain if query_domain == domain else f"{domain} (sorgu: {query_domain})"
                log(f"\n[{idx}/{total_domains}] Domain Taranıyor: {label}")

                dom_articles: List[Dict[str, Any]] = []
                fails: Dict[str, int] = {}
                methods: Dict[str, int] = {}
                rss_total = 0
                fetcher = TextFetcher(config["lang"],
                                      use_playwright=self.use_playwright,
                                      jina_key=self.jina_key)

                for start_d, end_d in ranges:
                    cands = self.rss_items(query_domain, start_d, end_d,
                                           config["lang"], config["gl"], config["ceid"])
                    rss_total += len(cands)
                    if not cands:
                        continue

                    # Aday havuzu hedeften geniş tutuluyor: engellenen sayfalar
                    # doğrudan kayba dönüşmesin diye.
                    pool = cands[: self.per_month * CANDIDATE_MULTIPLIER]
                    got = 0
                    for i in range(0, len(pool), self.workers):
                        if got >= self.per_month:
                            break
                        batch = pool[i:i + self.workers]
                        with ThreadPoolExecutor(max_workers=self.workers) as ex:
                            results = list(ex.map(
                                lambda c: self.process_candidate(c, fetcher, domain, config),
                                batch
                            ))
                        for res in results:
                            if res is None:
                                continue
                            if "_fail" in res:
                                fails[res["_fail"]] = fails.get(res["_fail"], 0) + 1
                                continue
                            if res["url"] in seen_urls:
                                fails["tekrar_eden_url"] = fails.get("tekrar_eden_url", 0) + 1
                                continue
                            if got >= self.per_month:
                                break
                            seen_urls.add(res["url"])
                            dom_articles.append(res)
                            methods[res["fetch_method"]] = methods.get(res["fetch_method"], 0) + 1
                            got += 1
                    time.sleep(0.3)

                all_articles.extend(dom_articles)
                method_str = ", ".join(f"{k}:{v}" for k, v in sorted(methods.items())) or "-"
                fail_str = ", ".join(f"{k}:{v}" for k, v in sorted(fails.items())) or "-"
                status = "BASARILI" if dom_articles else ("INDEKSTE_YOK" if rss_total == 0 else "HALA_BASARISIZ")

                log(f"  --> {len(dom_articles)} haber toplandı "
                    f"| RSS adayı: {rss_total} | yöntem: {method_str}")
                if not dom_articles:
                    log(f"  ⚠️  Kurtarılamadı ({status}) | sebepler: {fail_str}"
                        + (f" | not: {note}" if note else ""))

                report.append({
                    "domain": domain,
                    "query_domain": query_domain,
                    "category": cat_name,
                    "country": config["country"],
                    "status": status,
                    "collected": len(dom_articles),
                    "rss_candidates": rss_total,
                    "methods": methods,
                    "failures": fails,
                    "note": note,
                })

        return all_articles, report


def main() -> None:
    ap = argparse.ArgumentParser(description="0 haber çeken domainler için kurtarma kazıyıcısı")
    ap.add_argument("--per-month", type=int, default=DEFAULT_PER_MONTH,
                    help="Domain başına aylık hedef haber sayısı (varsayılan: 4)")
    ap.add_argument("--months", type=int, default=12, help="Kaç aylık geçmiş (varsayılan: 12)")
    ap.add_argument("--workers", type=int, default=5, help="Eşzamanlı indirme sayısı (varsayılan: 5)")
    ap.add_argument("--no-playwright", action="store_true",
                    help="Chromium katmanını kapat (hızlı ama JS'li siteler kurtarılamaz)")
    ap.add_argument("--jina-key", default=os.environ.get("JINA_API_KEY"),
                    help="r.jina.ai API anahtarı (opsiyonel son çare katmanı)")
    args = ap.parse_args()

    log("🚑 KURTARMA TURU BAŞLIYOR (yalnızca 0 haber çeken domainler)")
    scraper = RecoveryScraper(args.per_month, args.workers, args.months,
                              use_playwright=not args.no_playwright,
                              jina_key=args.jina_key)
    try:
        dataset, report = scraper.collect()
    finally:
        close_playwright()

    total = len(dataset)
    log(f"\n🎉 Kurtarma turunda toplam {total} benzersiz haber toplandı!")

    script_dir = os.path.dirname(os.path.abspath(__file__))
    half = total // 2
    parts = [dataset[:half], dataset[half:]]
    files = []
    for n, part in enumerate(parts, start=1):
        path = os.path.join(script_dir, f"dataset_recovery_part{n}.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump({
                "part": n,
                "source": "recovery_run",   # ana veri setinden ayrı tutulması için işaret
                "total_part_count": len(part),
                "articles": part,
            }, f, ensure_ascii=False, indent=4)
        files.append((path, len(part)))

    report_path = os.path.join(script_dir, "recovery_report.json")
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump({
            "run_date": datetime.now().isoformat(timespec="seconds"),
            "params": {"per_month": args.per_month, "months": args.months,
                       "workers": args.workers,
                       "playwright": not args.no_playwright,
                       "jina": bool(args.jina_key)},
            "total_collected": total,
            "domains": report,
        }, f, ensure_ascii=False, indent=4)

    log("\n✅ Kurtarma verisi AYRI dosyalara yazıldı (ana veri setine karıştırılmadı):")
    for path, cnt in files:
        log(f" 📂 ({cnt} Haber) {path}")
    log(f" 📄 Rapor: {report_path}")

    ok = [r for r in report if r["collected"] > 0]
    bad = [r for r in report if r["collected"] == 0]
    log(f"\n📊 Özet: {len(ok)}/{len(report)} domain kurtarıldı.")
    if ok:
        log("   Kurtarılanlar: " + ", ".join(f"{r['domain']}({r['collected']})" for r in ok))
    if bad:
        log("   Hâlâ 0 olanlar: " + ", ".join(f"{r['domain']}[{r['status']}]" for r in bad))


if __name__ == "__main__":
    main()
