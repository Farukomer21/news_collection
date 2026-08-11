"""
ANTALYA & TURİZM HABER KAZIYICISI — 11 kaynak, son 1 yıl, hedef 500-800 haber
===============================================================================

Hedef siteler:
  Yerel Siyaset/Belediyecilik:
    - akdenizmanset.com.tr
    - gunhaber.com.tr
    - akdenizgercek.com.tr
    - antalyanews.com.tr

  Turizm ve Otelcilik:
    - turizmdays.com
    - turizmguncel.com
    - turizmgazetesi.com

  Antalya Merkez/Büyükşehir:
    - korfezgazetesi.com
    - lidergazete.com
    - mygazete.com

  İlçe ve Turizm Bölgesi:
    - yenialanya.com
    - nehir.net

Colab kurulumu:
    !pip install -r requirements.txt
    !pip install playwright && playwright install chromium && playwright install-deps chromium

Kullanım:
    python HistoricalScraper/full_dataset_10k_scraper.py
    python HistoricalScraper/full_dataset_10k_scraper.py --target 700 --months 13 --workers 4 --parts 2
    python HistoricalScraper/full_dataset_10k_scraper.py --fresh
"""

import os
import json
import math
import argparse
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
from typing import List, Dict, Any, Optional, Tuple

# Ortak kazıma altyapısı kurtarma dosyasından geliyor.
# (python bu script'i çalıştırırken kendi klasörünü sys.path'e eklediği için
#  düz import çalışır; iki dosya aynı klasörde olmalı.)
try:
    from recover_failed_domains_scraper import (
        TextFetcher, RecoveryScraper, close_playwright, log, DecoderBlockedError,
        set_decode_interval,
    )
except ImportError as exc:  # pragma: no cover
    raise SystemExit(
        "recover_failed_domains_scraper.py bulunamadı. Bu dosya onunla aynı "
        "klasörde (HistoricalScraper/) olmalı.\nHata: %s" % exc
    )

# ----------------------------------------------------------------------------
# 11 HEDEF KAYNAK — Antalya yerel ve turizm haberleri
# ----------------------------------------------------------------------------
ALL_DOMAINS_BY_CATEGORY = {
    "antalya_local_politics": {
        "country": "Turkey",
        "category_type": "Local Politics",
        "lang": "tr", "gl": "TR", "ceid": "TR:tr",
        "domains": [
            {"domain": "akdenizmanset.com.tr"},
            {"domain": "gunhaber.com.tr"},
            {"domain": "akdenizgercek.com.tr"},
            {"domain": "antalyanews.com.tr"},
        ],
    },
    "turkey_tourism": {
        "country": "Turkey",
        "category_type": "Tourism",
        "lang": "tr", "gl": "TR", "ceid": "TR:tr",
        "domains": [
            {"domain": "turizmdays.com"},
            {"domain": "turizmguncel.com"},
            {"domain": "turizmgazetesi.com"},
        ],
    },
    "antalya_central": {
        "country": "Turkey",
        "category_type": "Local News",
        "lang": "tr", "gl": "TR", "ceid": "TR:tr",
        "domains": [
            {"domain": "korfezgazetesi.com"},
            {"domain": "lidergazete.com"},
            {"domain": "mygazete.com"},
        ],
    },
    "antalya_district": {
        "country": "Turkey",
        "category_type": "District News",
        "lang": "tr", "gl": "TR", "ceid": "TR:tr",
        "domains": [
            {"domain": "yenialanya.com"},
            {"domain": "nehir.net"},
        ],
    },
}

DEFAULT_TARGET = 700  # 500-800 arası hedef, orta nokta
CHECKPOINT_ARTICLES = "checkpoint_articles.jsonl"
CHECKPOINT_STATE = "checkpoint_state.json"
CHECKPOINT_DISCOVERY = "checkpoint_discovery.json"


def flat_domain_list() -> List[Dict[str, Any]]:
    """43 domaini kategori bilgisiyle birlikte düz listeye açar."""
    out = []
    for cat, cfg in ALL_DOMAINS_BY_CATEGORY.items():
        for entry in cfg["domains"]:
            out.append({
                "domain": entry["domain"],
                "query_domain": entry.get("query_domain", entry["domain"]),
                "note": entry.get("note", ""),
                "category": cat,
                "country": cfg["country"],
                "category_type": cfg["category_type"],
                "lang": cfg["lang"], "gl": cfg["gl"], "ceid": cfg["ceid"],
            })
    return out


def allocate_quotas(available: Dict[str, int], target: int) -> Dict[str, int]:
    """
    Hedefi domainlere adil dağıtır (water-filling).

    Önce herkese eşit pay düşünülür. Payını karşılayamayan küçük domainler
    kapasitelerinin tamamını alır ve devre dışı kalır; artan kontenjan kalan
    domainlere yeniden bölünür. Bu, 10.000 haberin birkaç büyük siteden
    gelmesini engeller.
    """
    quotas = {d: 0 for d in available}
    active = {d for d, cap in available.items() if cap > 0}
    remaining = target

    while active and remaining > 0:
        share = remaining / len(active)
        limited = {d for d in active if available[d] <= share}
        if not limited:
            # Kalan herkes payını karşılayabiliyor: eşit böl ve bitir.
            base = int(remaining // len(active))
            extra = remaining - base * len(active)
            for i, d in enumerate(sorted(active, key=lambda x: -available[x])):
                quotas[d] += base + (1 if i < extra else 0)
            remaining = 0
            break
        for d in limited:
            quotas[d] = available[d]
            remaining -= available[d]
            active.discard(d)

    return quotas


class FullDatasetScraper:

    def __init__(self, target: int, months: int, workers: int,
                 use_playwright: bool, jina_key: Optional[str],
                 article_budget: float = 60.0, give_up_after: int = 30):
        self.target = target
        self.months = months
        self.workers = workers
        self.use_playwright = use_playwright
        self.jina_key = jina_key
        self.article_budget = article_budget   # tek haber için saniye sınırı
        self.give_up_after = give_up_after     # üst üste kaç hatadan sonra domain bırakılır
        # RSS sorguları ve link çözme için kurtarma sınıfının yardımcılarını kullanıyoruz
        self.helper = RecoveryScraper(per_month=0, workers=workers, months=months,
                                      use_playwright=use_playwright, jina_key=jina_key)
        self.ranges = self.helper.get_monthly_ranges(months)

    # ------------------------------------------------------------------
    # 1. AŞAMA — KEŞİF
    # ------------------------------------------------------------------
    def discover(self, domains: List[Dict[str, Any]]) -> Dict[str, List[List[Dict[str, str]]]]:
        """
        Her domain için 12 ayın RSS sonuçlarını toplar (indirme yok, sadece liste).
        Dönen yapı: {domain: [ay1_adaylari, ay2_adaylari, ...]}
        """
        log(f"\n🔎 1/3 KEŞİF — {len(domains)} domain × {self.months} ay RSS taranıyor...")
        jobs = [(d, s, e) for d in domains for s, e in self.ranges]

        def probe(job):
            d, s, e = job
            return self.helper.rss_items(d["query_domain"], s, e, d["lang"], d["gl"], d["ceid"])

        with ThreadPoolExecutor(max_workers=min(6, self.workers)) as ex:
            results = list(ex.map(probe, jobs))

        by_domain: Dict[str, List[List[Dict[str, str]]]] = {}
        for i, d in enumerate(domains):
            by_domain[d["domain"]] = results[i * self.months:(i + 1) * self.months]
        return by_domain

    # ------------------------------------------------------------------
    # 3. AŞAMA — TOPLAMA
    # ------------------------------------------------------------------
    def fetch_domain(self, d: Dict[str, Any], months_cands: List[List[Dict[str, str]]],
                     quota: int, seen_urls: set) -> Tuple[List[Dict[str, Any]], Dict[str, int], Dict[str, int]]:
        """Bir domainin kotasını 12 aya yayarak doldurur."""
        articles: List[Dict[str, Any]] = []
        fails: Dict[str, int] = {}
        methods: Dict[str, int] = {}
        if quota <= 0:
            return articles, methods, fails

        fetcher = TextFetcher(d["lang"], use_playwright=self.use_playwright,
                              jina_key=self.jina_key)
        per_month = math.ceil(quota / max(len(months_cands), 1))
        deficit = 0        # dolduramayan aylardan devreden açık
        consecutive = 0    # üst üste başarısız haber sayısı (sigorta)

        for cands in months_cands:
            if len(articles) >= quota:
                break
            if consecutive >= self.give_up_after:
                # Site tamamen kapalı/engelli görünüyor: boşuna zaman harcamayalım.
                fails["domain_terk_edildi"] = fails.get("domain_terk_edildi", 0) + 1
                break
            want = min(per_month + deficit, quota - len(articles))
            got = 0
            # Aday havuzu hedeften geniş: engellenen sayfalar kayba dönüşmesin.
            for i in range(0, len(cands), self.workers):
                if got >= want or consecutive >= self.give_up_after:
                    break
                batch = cands[i:i + self.workers]
                with ThreadPoolExecutor(max_workers=self.workers) as ex:
                    results = list(ex.map(
                        lambda c: self.process(c, fetcher, d), batch))
                for res in results:
                    if res is None:
                        continue
                    if "_fail" in res:
                        fails[res["_fail"]] = fails.get(res["_fail"], 0) + 1
                        # Link çözülemedi hatası da domain sigortasına sayılır:
                        # decode_google_link zaten tek seferlik 30 sn beklemesini
                        # yaptı. Engel sürüyorsa burada oyalanmak yerine domaini
                        # bırakıp ara kayıtla sıradakine geçmek istiyoruz.
                        # (Terk edilen domain "tamam" sayılmadığı için sonraki
                        #  çalıştırmada baştan denenir, kalıcı kayıp olmaz.)
                        consecutive += 1
                        continue
                    if res["url"] in seen_urls:
                        fails["tekrar_eden_url"] = fails.get("tekrar_eden_url", 0) + 1
                        continue
                    if got >= want or len(articles) >= quota:
                        break
                    seen_urls.add(res["url"])
                    articles.append(res)
                    methods[res["fetch_method"]] = methods.get(res["fetch_method"], 0) + 1
                    got += 1
                    consecutive = 0   # başarı geldi, sigorta sayacı sıfırlanır
            deficit = max(0, want - got)

        return articles, methods, fails

    def process(self, cand: Dict[str, str], fetcher: TextFetcher,
                d: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        real_url = self.helper.decode_link(cand["google_link"])
        if not real_url:
            return {"_fail": "link_cozulemedi"}
        if self.helper.is_excluded(real_url):
            return {"_fail": "haber_disi_sayfa"}

        text, method, reason = fetcher.fetch(real_url, budget=self.article_budget)
        if not text:
            return {"_fail": reason}

        return {
            "domain": d["domain"],
            "title": cand["title"],
            "google_link": cand["google_link"],
            "url": real_url,
            "pub_date": cand["pub_date"],
            "full_text_length": len(text),
            "full_text": text,
            "country": d["country"],
            "category_group": d["category_type"],
            "category": d["category"],
            "fetch_method": method,
        }


# ----------------------------------------------------------------------------
# ARA KAYIT (checkpoint) — Colab koparsa kaldığı yerden devam
# ----------------------------------------------------------------------------
def load_checkpoint(script_dir: str) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    art_path = os.path.join(script_dir, CHECKPOINT_ARTICLES)
    st_path = os.path.join(script_dir, CHECKPOINT_STATE)
    articles, state = [], {"done_domains": [], "reports": []}
    if os.path.exists(art_path):
        with open(art_path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line:
                    try:
                        articles.append(json.loads(line))
                    except json.JSONDecodeError:
                        pass   # yarım yazılmış son satır (ani kopma) atlanır
    if os.path.exists(st_path):
        try:
            with open(st_path, "r", encoding="utf-8") as f:
                state = json.load(f)
        except json.JSONDecodeError:
            pass
    return articles, state


def save_checkpoint(script_dir: str, new_articles: List[Dict[str, Any]],
                    state: Dict[str, Any]) -> None:
    with open(os.path.join(script_dir, CHECKPOINT_ARTICLES), "a", encoding="utf-8") as f:
        for a in new_articles:
            f.write(json.dumps(a, ensure_ascii=False) + "\n")
    with open(os.path.join(script_dir, CHECKPOINT_STATE), "w", encoding="utf-8") as f:
        json.dump(state, f, ensure_ascii=False, indent=2)


def main() -> None:
    ap = argparse.ArgumentParser(description="Antalya & Turizm 11 kaynak, son 1 yıl, 500-800 haber toplama")
    ap.add_argument("--target", type=int, default=DEFAULT_TARGET,
                    help=f"Toplanacak toplam haber sayısı (varsayılan: {DEFAULT_TARGET})")
    ap.add_argument("--months", type=int, default=13, help="Kaç aylık geçmiş (varsayılan: 13)")
    ap.add_argument("--workers", type=int, default=4, help="Eşzamanlı indirme (varsayılan: 4)")
    ap.add_argument("--parts", type=int, default=2,
                    help="Çıktı kaç eşit dosyaya bölünsün (varsayılan: 2)")
    ap.add_argument("--no-playwright", action="store_true",
                    help="Chromium katmanını kapat (hızlı ama JS'li siteler kurtarılamaz)")
    ap.add_argument("--jina-key", default=os.environ.get("JINA_API_KEY"),
                    help="r.jina.ai API anahtarı (opsiyonel son çare katmanı)")
    ap.add_argument("--fresh", action="store_true",
                    help="Ara kayıtları yok sayıp sıfırdan başla")
    ap.add_argument("--article-timeout", type=float, default=60.0,
                    help="Tek bir haber için toplam saniye sınırı (varsayılan: 60)")
    ap.add_argument("--give-up-after", type=int, default=30,
                    help="Bir domainde üst üste kaç başarısızlıktan sonra vazgeçilsin "
                         "(varsayılan: 30)")
    ap.add_argument("--decode-interval", type=float, default=0.35,
                    help="Google link çözme işlemleri arası minimum saniye (global). "
                         "Google IP'yi kısıtlıyorsa yükseltin, ör. 1.5 (varsayılan: 0.35)")
    args = ap.parse_args()
    set_decode_interval(args.decode_interval)

    script_dir = os.path.dirname(os.path.abspath(__file__))
    if args.fresh:
        for name in (CHECKPOINT_ARTICLES, CHECKPOINT_STATE, CHECKPOINT_DISCOVERY):
            p = os.path.join(script_dir, name)
            if os.path.exists(p):
                os.remove(p)

    all_articles, state = load_checkpoint(script_dir)
    done = set(state.get("done_domains", []))
    reports = state.get("reports", [])
    failed_domains: List[Dict[str, str]] = []   # bu turda hata verip atlanan domainler
    # ESKİ TURLARIN ONARIMI: önceki sürüm, Google link çözücüsünün geçici
    # kısıtlaması yüzünden sıfır haber veren domainleri de "tamam" işaretliyordu.
    # Böyle domainler bulunursa işaret kaldırılır ki bu turda tekrar denensinler.
    repaired = []
    for r in reports:
        if r.get("collected", 0) == 0 and "domain_terk_edildi" in (r.get("failures") or {}):
            if r["domain"] in done:
                done.discard(r["domain"])
                repaired.append(r["domain"])
    if repaired:
        reports = [r for r in reports if r["domain"] not in repaired]
        log(f"🔧 Önceki turda boş kalan {len(repaired)} domainin 'tamam' işareti "
            f"kaldırıldı, tekrar denenecek:")
        log("   " + ", ".join(repaired))

    if all_articles:
        log(f"♻️  Ara kayıt bulundu: {len(all_articles)} haber, {len(done)} domain tamam. "
            f"Kaldığı yerden devam ediliyor. (sıfırdan başlamak için --fresh)")

    log(f"🚀 HEDEF: {args.target} haber | 11 kaynak | son {args.months} ay")
    log(f"📋 Siteler: akdenizmanset, gunhaber, akdenizgercek, antalyanews, "
        f"turizmdays, turizmguncel, turizmgazetesi, korfezgazetesi, "
        f"lidergazete, mygazete, yenialanya, nehir.net")
    scraper = FullDatasetScraper(args.target, args.months, args.workers,
                                 use_playwright=not args.no_playwright,
                                 jina_key=args.jina_key,
                                 article_budget=args.article_timeout,
                                 give_up_after=args.give_up_after)
    domains = flat_domain_list()

    try:
        # --- 1. KEŞİF -------------------------------------------------------
        # Sonuç diske yazılır; yeniden başlatmada 516 RSS isteği tekrar atılmaz.
        # Tarih aralığı veya ay sayısı değişmişse önbellek geçersiz sayılır.
        disc_path = os.path.join(script_dir, CHECKPOINT_DISCOVERY)
        cands_by_domain = None
        if os.path.exists(disc_path):
            try:
                with open(disc_path, "r", encoding="utf-8") as f:
                    cached = json.load(f)
                if cached.get("ranges") == [list(r) for r in scraper.ranges]:
                    cands_by_domain = cached["candidates"]
                    log(f"♻️  Keşif önbellekten yüklendi ({disc_path}), RSS taraması atlandı.")
                else:
                    log("   Keşif önbelleği eski tarih aralığına ait, yeniden taranıyor.")
            except (json.JSONDecodeError, KeyError):
                pass

        if cands_by_domain is None:
            cands_by_domain = scraper.discover(domains)
            with open(disc_path, "w", encoding="utf-8") as f:
                json.dump({"ranges": [list(r) for r in scraper.ranges],
                           "candidates": cands_by_domain}, f, ensure_ascii=False)

        available = {d["domain"]: sum(len(m) for m in cands_by_domain[d["domain"]])
                     for d in domains}
        total_avail = sum(available.values())
        log(f"   Toplam aday havuzu: {total_avail} haber")
        if total_avail < args.target:
            log(f"   ⚠️  Havuz hedeften küçük! En fazla ~{total_avail} haber alınabilir.")

        # --- 2. KOTA --------------------------------------------------------
        log("\n📐 2/3 KOTA DAĞITIMI (adil paylaşım)")
        quotas = allocate_quotas(available, args.target)
        for d in domains:
            dom = d["domain"]
            if available[dom] == 0:
                log(f"   {dom:24s} kota=  0  (aday yok{': ' + d['note'] if d['note'] else ''})")
            else:
                mark = " [kapasite sınırı]" if quotas[dom] >= available[dom] else ""
                log(f"   {dom:24s} kota={quotas[dom]:4d}  / mevcut {available[dom]:5d}{mark}")
        log(f"   Dağıtılan toplam kota: {sum(quotas.values())}")

        # --- 3. TOPLAMA -----------------------------------------------------
        log(f"\n📥 3/3 TOPLAMA BAŞLIYOR ({args.workers} paralel indirme)")

        # Ara kayıttaki haberler domain bazında gruplanır. Kopma tam da bir
        # domainin ortasında olduysa (haberler diske yazılmış ama "tamam" işareti
        # yazılamamışsa) o domain sıfırdan değil, EKSİĞİ KADAR tamamlanır;
        # kotasını aşan fazlalık varsa kırpılır.
        by_domain: Dict[str, List[Dict[str, Any]]] = {}
        for a in all_articles:
            by_domain.setdefault(a["domain"], []).append(a)

        trimmed = 0
        for dom, arts in by_domain.items():
            if len(arts) > quotas.get(dom, 0):
                trimmed += len(arts) - quotas.get(dom, 0)
                by_domain[dom] = arts[:quotas.get(dom, 0)]
        if trimmed:
            all_articles = [a for arts in by_domain.values() for a in arts]
            log(f"   ℹ️  Kotayı aşan {trimmed} haber kırpıldı (ara kayıt fazlası).")

        seen_urls = {a["url"] for a in all_articles}

        for i, d in enumerate(domains, start=1):
            dom = d["domain"]
            have = len(by_domain.get(dom, []))

            if dom in done:
                log(f"[{i}/{len(domains)}] {dom} — ara kayıttan atlandı ({have} haber)")
                continue
            if quotas[dom] == 0:
                done.add(dom)
                reports.append({"domain": dom, "collected": 0, "quota": 0,
                                "available": available[dom], "note": d["note"],
                                "methods": {}, "failures": {}})
                continue

            need = quotas[dom] - have
            if need <= 0:
                done.add(dom)
                reports.append({"domain": dom, "collected": have, "quota": quotas[dom],
                                "available": available[dom], "note": d["note"],
                                "methods": {}, "failures": {}})
                save_checkpoint(script_dir, [], {"done_domains": sorted(done), "reports": reports})
                continue

            if have:
                log(f"[{i}/{len(domains)}] {dom} — ara kayıtta {have} haber var, "
                    f"{need} tane daha alınacak...")
            else:
                log(f"[{i}/{len(domains)}] {dom} — hedef {quotas[dom]} haber...")

            # Bir domainde beklenmedik bir hata çıkarsa (site çöker, DNS gider,
            # SSL patlar, kütüphane hata fırlatır...) SADECE o domain kaybedilir.
            # Diğer 42 domain etkilenmez, tur devam eder, o domain "tamam"
            # işaretlenmediği için sonraki çalıştırmada tekrar denenir.
            try:
                arts, methods, fails = scraper.fetch_domain(
                    d, cands_by_domain[dom], need, seen_urls)
            except DecoderBlockedError as exc:
                # Google tarafı uzun süredir kesintisiz engelliyor. Bu tek bir
                # domainin sorunu değil, tüm tur için geçerli: domain domain
                # denemeye devam etmek anlamsız, turu burada bitiriyoruz.
                log(f"\n🛑 {exc}")
                break
            except Exception as exc:
                log(f"    ❌ {dom} atlandı — beklenmedik hata: {type(exc).__name__}: {exc}")
                log(f"       (bu domain 'tamam' sayılmadı; sonraki çalıştırmada tekrar denenecek)")
                failed_domains.append({"domain": dom, "error": f"{type(exc).__name__}: {exc}"})
                continue

            all_articles.extend(arts)
            collected = have + len(arts)

            method_str = ", ".join(f"{k}:{v}" for k, v in sorted(methods.items())) or "-"
            log(f"    --> {collected}/{quotas[dom]} toplandı | yöntem: {method_str}"
                + (f" | eleme: {fails}" if fails and collected < quotas[dom] else ""))

            # Hiç haber alamadan terk edilen domain "tamam" SAYILMAZ; aksi halde
            # sonraki çalıştırmada atlanır ve o domain kalıcı olarak kaybedilir.
            abandoned = collected == 0 and "domain_terk_edildi" in fails
            if abandoned:
                log(f"    ⚠️  {dom} hiç haber vermedi, 'tamam' sayılmadı — "
                    f"tekrar çalıştırınca yeniden denenecek.")
            else:
                done.add(dom)
            reports.append({"domain": dom, "collected": collected, "quota": quotas[dom],
                            "available": available[dom], "note": d["note"],
                            "methods": methods, "failures": fails})
            # Her domain sonunda diske yaz: kopma olursa buradan devam edilir.
            save_checkpoint(script_dir, arts, {"done_domains": sorted(done), "reports": reports})
            log(f"    💾 ara kayıt: toplam {len(all_articles)} haber")

    except KeyboardInterrupt:
        log("\n⏹️  Durduruldu. Ara kayıt korundu; tekrar çalıştırınca devam eder.")
    except Exception as exc:
        # Domain döngüsünün DIŞINDA bir yerde patlarsa (keşif aşaması, kota
        # hesabı, disk hatası...) yine de o ana kadar toplananlar korunur ve
        # aşağıdaki çıktı bloğu çalışır.
        import traceback
        log(f"\n💥 Beklenmedik hata: {type(exc).__name__}: {exc}")
        log(traceback.format_exc())
        log("   Toplanan haberler korundu; tekrar çalıştırınca kaldığı yerden devam eder.")
    finally:
        close_playwright()

    if failed_domains:
        log(f"\n⚠️  Bu turda {len(failed_domains)} domain hata verdi ve atlandı:")
        for f in failed_domains:
            log(f"   - {f['domain']}: {f['error']}")
        log("   Bunları almak için script'i tekrar çalıştırın (--fresh KULLANMAYIN).")

    # --- ÇIKTI --------------------------------------------------------------
    total = len(all_articles)
    log(f"\n🎉 Toplam {total} benzersiz haber toplandı (hedef {args.target}).")
    if total == 0:
        return

    n = max(1, args.parts)
    size = total // n
    files = []
    for p in range(n):
        chunk = all_articles[p * size:] if p == n - 1 else all_articles[p * size:(p + 1) * size]
        path = os.path.join(script_dir, f"dataset_full_part{p + 1}.json")
        with open(path, "w", encoding="utf-8") as f:
            json.dump({"part": p + 1, "total_part_count": len(chunk), "articles": chunk},
                      f, ensure_ascii=False, indent=4)
        files.append((path, len(chunk)))

    by_domain_count: Dict[str, int] = {}
    by_cat: Dict[str, int] = {}
    for a in all_articles:
        by_domain_count[a["domain"]] = by_domain_count.get(a["domain"], 0) + 1
        by_cat[a["category"]] = by_cat.get(a["category"], 0) + 1

    report_path = os.path.join(script_dir, "full_dataset_report.json")
    with open(report_path, "w", encoding="utf-8") as f:
        json.dump({
            "run_date": datetime.now().isoformat(timespec="seconds"),
            "target": args.target, "collected": total,
            "params": {"months": args.months, "workers": args.workers,
                       "parts": args.parts, "playwright": not args.no_playwright},
            "by_domain": by_domain_count, "by_category": by_cat,
            "domains": reports,
        }, f, ensure_ascii=False, indent=4)

    log(f"\n✅ Veri seti {n} eşit dosyaya bölündü:")
    for path, cnt in files:
        log(f" 📂 ({cnt} haber) {path}")
    log(f" 📄 Rapor: {report_path}")
    log(f"\n📊 Domain dağılımı: {by_domain_count}")
    log(f"📊 Kategori dağılımı: {by_cat}")
    log("\nℹ️  Ara kayıt dosyaları (checkpoint_*) silinmedi. Yeni bir tur için --fresh kullanın.")


if __name__ == "__main__":
    main()
