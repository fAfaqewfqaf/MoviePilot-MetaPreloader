import asyncio
from datetime import datetime, timedelta
import threading
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
import pytz

from app.api.endpoints.system import fetch_image
from app.chain.media import MediaChain
from app.chain.recommend import RecommendChain
from app.plugins import _PluginBase
from app.schemas.types import MediaSource, MediaType
from app.sdk.config import settings
from app.sdk.logging import logger

MAX_HISTORY = 20

# Track one-time startup preload per container lifecycle and guard concurrent runs across reloads.
_STARTUP_TRIGGERED = False
_RUN_LOCK = threading.Lock()


def _clamp_int(val: Any, default: int, low: int, high: int) -> int:
    try:
        if val is None or str(val).strip() == "":
            return default
        parsed = int(float(str(val).strip()))
    except (TypeError, ValueError):
        return default
    return max(low, min(high, parsed))


def _field(item: Any, name: str) -> Any:
    if isinstance(item, dict):
        return item.get(name)
    return getattr(item, name, None)


def _normalize_media_type(raw_type: Any) -> Optional[MediaType]:
    if isinstance(raw_type, MediaType):
        return raw_type
    val = str(raw_type or "").strip().lower()
    if val in ("电影", "電影", "movie", "movies"):
        return MediaType.MOVIE
    if val in ("电视剧", "電視劇", "tv", "series", "show", "anime"):
        return MediaType.TV
    return None


def _normalize_image_url(raw_url: Any, tmdb_size: str = "w500") -> Optional[str]:
    if not raw_url:
        return None
    url = str(raw_url).strip()
    if not url:
        return None
    if url.startswith("/"):
        domain = str(getattr(settings, "TMDB_IMAGE_DOMAIN", "image.tmdb.org") or "image.tmdb.org").strip("/")
        return f"https://{domain}/t/p/{tmdb_size}{url}"
    if url.lower().startswith(("http://", "https://")):
        return url
    return None


def _extract_detail_target(
    item: Any,
    fallback_source: MediaSource,
) -> Optional[Tuple[int, Optional[MediaType], MediaSource, str]]:
    mtype = _normalize_media_type(_field(item, "type"))
    tmdb_id = _field(item, "tmdb_id")
    if tmdb_id:
        return (0, mtype, MediaSource.TMDB, str(tmdb_id))
    douban_id = _field(item, "douban_id")
    if douban_id:
        return (1, mtype, MediaSource.Douban, str(douban_id))
    bangumi_id = _field(item, "bangumi_id")
    if bangumi_id:
        return (2, mtype, MediaSource.Bangumi, str(bangumi_id))
    raw_id = _field(item, "id")
    if raw_id and fallback_source in (MediaSource.TMDB, MediaSource.Douban, MediaSource.Bangumi):
        prio = 0 if fallback_source == MediaSource.TMDB else (1 if fallback_source == MediaSource.Douban else 2)
        return (prio, mtype, fallback_source, str(raw_id))
    return None


class MetaPreloader(_PluginBase):
    # 插件名稱
    plugin_name = "中繼資料預載加速"
    # 插件描述
    plugin_desc = "啟動延遲與定時預載 TMDB／豆瓣／Bangumi 推薦榜單、海報圖片快取與媒體詳情，大幅提升瀏覽與點開速度。"
    # 插件圖標
    plugin_icon = "https://raw.githubusercontent.com/fAfaqewfqaf/MoviePilot-MetaPreloader/main/icons/metapreloader.svg"
    # 插件版本
    plugin_version = "1.1.0"
    # 插件作者
    plugin_author = "fAfaqewfqaf"
    # 作者主頁
    author_url = "https://github.com/fAfaqewfqaf/MoviePilot-MetaPreloader"
    # 插件配置項 ID 前綴
    plugin_config_prefix = "metapreloader_"
    # 加載順序
    plugin_order = 20
    # 可使用的用戶級別
    auth_level = 1

    _enabled: bool = False
    _onlyonce: bool = False
    _run_on_startup: bool = True
    _startup_delay: int = 60
    _cron: str = "0 */6 * * *"
    _enable_tmdb: bool = True
    _enable_douban: bool = True
    _enable_bangumi: bool = True
    _max_pages: int = 3
    _preload_images: bool = True
    _preload_backdrops: bool = True
    _preload_details: bool = True
    _max_details: int = 250
    _detail_delay_ms: int = 150

    _scheduler: Optional[BackgroundScheduler] = None
    _stop_event: Optional[threading.Event] = None

    def init_plugin(self, config: Optional[dict] = None) -> None:
        global _STARTUP_TRIGGERED
        self.stop_service()
        self._stop_event = threading.Event()

        if config is not None:
            self._enabled = bool(config.get("enabled", False))
            self._onlyonce = bool(config.get("onlyonce", False))
            self._run_on_startup = bool(config.get("run_on_startup", True))
            self._startup_delay = _clamp_int(config.get("startup_delay"), 60, 5, 600)
            self._cron = str(config.get("cron") or "0 */6 * * *").strip() or "0 */6 * * *"
            self._enable_tmdb = bool(config.get("enable_tmdb", True))
            self._enable_douban = bool(config.get("enable_douban", True))
            self._enable_bangumi = bool(config.get("enable_bangumi", True))
            self._max_pages = _clamp_int(config.get("max_pages"), 3, 1, 10)
            self._preload_images = bool(config.get("preload_images", True))
            self._preload_backdrops = bool(config.get("preload_backdrops", True))
            self._preload_details = bool(config.get("preload_details", True))
            self._max_details = _clamp_int(config.get("max_details"), 250, 0, 1000)
            self._detail_delay_ms = _clamp_int(config.get("detail_delay_ms"), 150, 0, 2000)

        if self._onlyonce:
            self._onlyonce = False
            _STARTUP_TRIGGERED = True
            self.update_config(self._current_config())
            self._schedule_once(delay_seconds=2, trigger_label="手動立即執行")
        elif self._enabled and self._run_on_startup and not _STARTUP_TRIGGERED:
            _STARTUP_TRIGGERED = True
            self._schedule_once(delay_seconds=self._startup_delay, trigger_label="啟動延遲")

    def _current_config(self) -> Dict[str, Any]:
        return {
            "enabled": self._enabled,
            "onlyonce": self._onlyonce,
            "run_on_startup": self._run_on_startup,
            "startup_delay": self._startup_delay,
            "cron": self._cron,
            "enable_tmdb": self._enable_tmdb,
            "enable_douban": self._enable_douban,
            "enable_bangumi": self._enable_bangumi,
            "max_pages": self._max_pages,
            "preload_images": self._preload_images,
            "preload_backdrops": self._preload_backdrops,
            "preload_details": self._preload_details,
            "max_details": self._max_details,
            "detail_delay_ms": self._detail_delay_ms,
        }

    def _schedule_once(self, delay_seconds: int, trigger_label: str) -> None:
        tz = pytz.timezone(settings.TZ)
        self._scheduler = BackgroundScheduler(timezone=tz)
        run_at = datetime.now(tz=tz) + timedelta(seconds=delay_seconds)
        self._scheduler.add_job(
            func=self._run_preload,
            args=[trigger_label],
            trigger="date",
            run_date=run_at,
            name=f"中繼資料預載（{trigger_label}）",
        )
        self._scheduler.start()
        logger.info(f"[中繼資料預載加速] 已排程於 {delay_seconds} 秒後執行（{trigger_label}）。")

    def _run_preload_cron(self) -> None:
        self._run_preload("定時排程")

    def _run_preload(self, trigger_label: str = "定時排程") -> None:
        if not _RUN_LOCK.acquire(blocking=False):
            logger.info(f"[中繼資料預載加速] 已有預載任務正在執行，略過本次觸發（{trigger_label}）。")
            return
        try:
            asyncio.run(self._async_preload(trigger_label))
        except Exception as e:
            logger.error(f"[中繼資料預載加速] 執行過程發生未預期錯誤：{e}")
        finally:
            _RUN_LOCK.release()

    def _build_list_tasks(
        self,
        chain: RecommendChain,
    ) -> List[Tuple[str, MediaSource, Callable[[int], Awaitable[Any]]]]:
        tasks: List[Tuple[str, MediaSource, Callable[[int], Awaitable[Any]]]] = []
        if self._enable_tmdb:
            tasks.extend(
                [
                    ("TMDB 流行趨勢", MediaSource.TMDB, lambda p: chain.async_tmdb_trending(page=p)),
                    ("TMDB 熱門電影", MediaSource.TMDB, lambda p: chain.async_tmdb_movies(page=p)),
                    ("TMDB 熱門劇集", MediaSource.TMDB, lambda p: chain.async_tmdb_tvs(page=p)),
                ]
            )
        if self._enable_douban:
            tasks.extend(
                [
                    ("豆瓣正在熱映", MediaSource.Douban, lambda p: chain.async_douban_movie_showing(page=p)),
                    ("豆瓣熱門電影", MediaSource.Douban, lambda p: chain.async_douban_movie_hot(page=p)),
                    ("豆瓣熱門電視劇", MediaSource.Douban, lambda p: chain.async_douban_tv_hot(page=p)),
                    ("豆瓣華語口碑劇集榜", MediaSource.Douban, lambda p: chain.async_douban_tv_weekly_chinese(page=p)),
                    ("豆瓣全球口碑劇集榜", MediaSource.Douban, lambda p: chain.async_douban_tv_weekly_global(page=p)),
                    ("豆瓣熱門動畫", MediaSource.Douban, lambda p: chain.async_douban_tv_animation(page=p)),
                    ("豆瓣電影 Top250", MediaSource.Douban, lambda p: chain.async_douban_movie_top250(page=p)),
                ]
            )
        if self._enable_bangumi:
            tasks.append(("Bangumi 每日放送", MediaSource.Bangumi, lambda p: chain.async_bangumi_calendar(page=p)))
        return tasks

    def _stopped(self) -> bool:
        return self._stop_event is not None and self._stop_event.is_set()

    async def _warm_images(self, poster_urls: List[str]) -> Tuple[int, int]:
        sem = asyncio.Semaphore(6)
        ok_count = 0
        err_count = 0

        async def _fetch_one(url: str) -> None:
            nonlocal ok_count, err_count
            if self._stopped():
                return
            async with sem:
                if self._stopped():
                    return
                try:
                    resp = await fetch_image(url=url, use_cache=True)
                    if resp is not None:
                        ok_count += 1
                    else:
                        err_count += 1
                except Exception:
                    err_count += 1

        await asyncio.gather(*(_fetch_one(u) for u in poster_urls), return_exceptions=True)
        return ok_count, err_count

    async def _warm_details(
        self,
        targets: List[Tuple[int, Optional[MediaType], MediaSource, str]],
        seen_backdrops: set[str],
    ) -> Tuple[int, int, int]:
        media_chain = MediaChain()
        targets_sorted = sorted(targets, key=lambda x: (x[0], x[3]))[: self._max_details]
        ok_count = 0
        err_count = 0
        extra_backdrops = 0
        delay_sec = self._detail_delay_ms / 1000.0

        for _, mtype, source, mid in targets_sorted:
            if self._stopped():
                break
            try:
                info = await media_chain.async_recognize_media(
                    mtype=mtype,
                    media_source=source,
                    media_id=mid,
                    cache=True,
                )
                if info is not None:
                    ok_count += 1
                    if self._preload_backdrops and not self._stopped():
                        b_url = _normalize_image_url(_field(info, "backdrop_path"), tmdb_size="original")
                        if b_url and b_url not in seen_backdrops:
                            seen_backdrops.add(b_url)
                            try:
                                resp = await fetch_image(url=b_url, use_cache=True)
                                if resp is not None:
                                    extra_backdrops += 1
                            except Exception:
                                pass
                else:
                    err_count += 1
            except Exception:
                err_count += 1
            if delay_sec > 0 and not self._stopped():
                await asyncio.sleep(delay_sec)
        return ok_count, err_count, extra_backdrops

    async def _async_preload(self, trigger_label: str) -> None:
        started = time.monotonic()
        chain = RecommendChain()
        list_tasks = self._build_list_tasks(chain)
        if not list_tasks:
            logger.warning("[中繼資料預載加速] 未啟用任何推薦來源，略過預載。")
            return

        logger.info(
            f"[中繼資料預載加速] 開始執行預載（觸發：{trigger_label}，榜單：{len(list_tasks)} 個，頁數：{self._max_pages} 頁）..."
        )

        lists_ok = 0
        lists_err = 0
        seen_posters: set[str] = set()
        poster_urls: List[str] = []
        seen_backdrops: set[str] = set()
        backdrop_urls: List[str] = []
        seen_targets: set[Tuple[str, str]] = set()
        detail_targets: List[Tuple[int, Optional[MediaType], MediaSource, str]] = []

        for label, fallback_source, fn in list_tasks:
            for page in range(1, self._max_pages + 1):
                if self._stopped():
                    break
                try:
                    items = await fn(page) or []
                    lists_ok += 1
                    for item in items:
                        poster = _normalize_image_url(_field(item, "poster_path"), tmdb_size="w500")
                        if poster and poster not in seen_posters:
                            seen_posters.add(poster)
                            poster_urls.append(poster)
                        backdrop = _normalize_image_url(_field(item, "backdrop_path"), tmdb_size="original")
                        if backdrop and backdrop not in seen_backdrops:
                            seen_backdrops.add(backdrop)
                            backdrop_urls.append(backdrop)
                        target = _extract_detail_target(item, fallback_source)
                        if target:
                            key = (target[2].value, target[3])
                            if key not in seen_targets:
                                seen_targets.add(key)
                                detail_targets.append(target)
                except Exception as e:
                    lists_err += 1
                    logger.warning(f"[中繼資料預載加速] 預載榜單《{label}》第 {page} 頁失敗：{e}")
            if self._stopped():
                break

        images_ok = 0
        if self._preload_images and poster_urls and not self._stopped():
            images_ok, _ = await self._warm_images(poster_urls)

        backdrops_ok = 0
        if self._preload_backdrops and backdrop_urls and not self._stopped():
            backdrops_ok, _ = await self._warm_images(backdrop_urls)

        details_ok = 0
        if self._preload_details and self._max_details > 0 and detail_targets and not self._stopped():
            details_ok, _, extra_backdrops = await self._warm_details(detail_targets, seen_backdrops)
            backdrops_ok += extra_backdrops

        elapsed = round(time.monotonic() - started, 1)
        self._record_history(
            trigger=trigger_label,
            lists_ok=lists_ok,
            lists_err=lists_err,
            images_ok=images_ok,
            backdrops_ok=backdrops_ok,
            details_ok=details_ok,
            elapsed_s=elapsed,
        )
        logger.info(
            f"[中繼資料預載加速] 預載完成（{trigger_label}）："
            f"榜單成功 {lists_ok} 頁／失敗 {lists_err} 頁，海報 {images_ok}/{len(poster_urls)} 張，"
            f"橫幅 {backdrops_ok} 張，詳情 {details_ok} 筆，耗時 {elapsed} 秒。"
        )

    def _record_history(
        self,
        trigger: str,
        lists_ok: int,
        lists_err: int,
        images_ok: int,
        backdrops_ok: int,
        details_ok: int,
        elapsed_s: float,
    ) -> None:
        history = self.get_data("history") or []
        if not isinstance(history, list):
            history = []
        now_str = datetime.now(tz=pytz.timezone(settings.TZ)).strftime("%Y-%m-%d %H:%M:%S")
        history.insert(
            0,
            {
                "trigger": trigger,
                "lists": f"{lists_ok} 成功 / {lists_err} 失敗",
                "images": f"{images_ok} 海報 / {backdrops_ok} 橫幅",
                "details": details_ok,
                "elapsed": f"{elapsed_s}s",
                "time": now_str,
            },
        )
        self.save_data("history", history[:MAX_HISTORY])

    def get_state(self) -> bool:
        return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def get_api(self) -> List[Dict[str, Any]]:
        return []

    def get_service(self) -> List[Dict[str, Any]]:
        if not self._enabled or not self._cron:
            return []
        try:
            trigger = CronTrigger.from_crontab(self._cron)
        except Exception as e:
            logger.warning(f"[中繼資料預載加速] Cron 表達式「{self._cron}」無效（{e}），改用預設 0 */6 * * *。")
            trigger = CronTrigger.from_crontab("0 */6 * * *")
        return [
            {
                "id": "MetaPreloader",
                "name": "中繼資料預載定時任務",
                "trigger": trigger,
                "func": self._run_preload_cron,
                "kwargs": {},
            }
        ]

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        return [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "enabled", "label": "啟用插件"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "run_on_startup", "label": "啟動時延遲自動預載"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "onlyonce", "label": "立即執行一次"}}
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "startup_delay",
                                            "label": "啟動延遲秒數（5–600 秒）",
                                            "type": "number",
                                            "placeholder": "60",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "cron",
                                            "label": "定時排程（Cron 表達式）",
                                            "placeholder": "0 */6 * * *",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "enable_tmdb", "label": "預載 TMDB 榜單"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "enable_douban", "label": "預載豆瓣榜單"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "enable_bangumi", "label": "預載 Bangumi 榜單"}}
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "preload_images", "label": "預載海報本地圖片快取"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "preload_backdrops", "label": "預載背景橫幅快取 (Backdrop)"},
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {"model": "preload_details", "label": "預載媒體詳情快取"},
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "max_pages",
                                            "label": "每榜單預載頁數（1–10）",
                                            "type": "number",
                                            "placeholder": "3",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "max_details",
                                            "label": "每次詳情預載上限（0–1000 筆）",
                                            "type": "number",
                                            "placeholder": "250",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VTextField",
                                        "props": {
                                            "model": "detail_delay_ms",
                                            "label": "詳情請求間隔（毫秒）",
                                            "type": "number",
                                            "placeholder": "150",
                                        },
                                    }
                                ],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VAlert",
                                        "props": {
                                            "type": "info",
                                            "variant": "tonal",
                                            "text": "會在啟動延遲或排程時自動預熱推薦／探索榜單、海報／背景橫幅圖片快取（需開啟系統 GLOBAL_IMAGE_CACHE）與媒體詳情，以空間與背景請求換取介面秒開體驗。",
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                ],
            }
        ], {
            "enabled": False,
            "onlyonce": False,
            "run_on_startup": True,
            "startup_delay": 60,
            "cron": "0 */6 * * *",
            "enable_tmdb": True,
            "enable_douban": True,
            "enable_bangumi": True,
            "max_pages": 3,
            "preload_images": True,
            "preload_backdrops": True,
            "preload_details": True,
            "max_details": 250,
            "detail_delay_ms": 150,
        }

    def get_page(self) -> List[dict]:
        history = self.get_data("history") or []
        if not isinstance(history, list):
            history = []

        if not self._enabled:
            status_text = "插件目前未啟用，不會在啟動或排程時自動預載。"
            alert_type = "warning"
        else:
            sources: List[str] = []
            if self._enable_tmdb:
                sources.append("TMDB")
            if self._enable_douban:
                sources.append("豆瓣")
            if self._enable_bangumi:
                sources.append("Bangumi")
            src_str = " / ".join(sources) if sources else "無"
            status_text = (
                f"預載來源：{src_str}（各 {self._max_pages} 頁）｜"
                f"海報快取：{'開啟' if self._preload_images else '關閉'}｜"
                f"背景橫幅：{'開啟' if self._preload_backdrops else '關閉'}｜"
                f"詳情快取：{'上限 ' + str(self._max_details) + ' 筆' if self._preload_details else '關閉'}｜"
                f"排程：{self._cron}"
            )
            alert_type = "success"

        rows = [
            {
                "component": "tr",
                "props": {"class": "text-sm"},
                "content": [
                    {"component": "td", "text": str(item.get("trigger", ""))},
                    {"component": "td", "text": str(item.get("lists", ""))},
                    {"component": "td", "text": str(item.get("images", 0))},
                    {"component": "td", "text": str(item.get("details", 0))},
                    {"component": "td", "text": str(item.get("elapsed", ""))},
                    {"component": "td", "text": str(item.get("time", ""))},
                ],
            }
            for item in history
        ]

        content: List[dict] = [
            {"component": "VAlert", "props": {"type": alert_type, "variant": "tonal", "text": status_text}}
        ]
        if rows:
            content.append(
                {
                    "component": "VTable",
                    "props": {"hover": True, "class": "mt-3"},
                    "content": [
                        {
                            "component": "thead",
                            "content": [
                                {
                                    "component": "tr",
                                    "content": [
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "觸發方式"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "推薦榜單（頁）"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "海報／橫幅快取"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "詳情預載數"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "耗時"},
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "完成時間"},
                                    ],
                                }
                            ],
                        },
                        {"component": "tbody", "content": rows},
                    ],
                }
            )
        else:
            content.append(
                {
                    "component": "VAlert",
                    "props": {
                        "type": "info",
                        "variant": "text",
                        "class": "mt-2",
                        "text": "尚無中繼資料預載執行紀錄。",
                    },
                }
            )
        return content

    def stop_service(self) -> None:
        try:
            if self._stop_event:
                self._stop_event.set()
            if self._scheduler:
                self._scheduler.remove_all_jobs()
                if self._scheduler.running:
                    self._scheduler.shutdown(wait=False)
                self._scheduler = None
        except Exception as e:
            logger.error(f"[中繼資料預載加速] 停止服務失敗：{e}")
