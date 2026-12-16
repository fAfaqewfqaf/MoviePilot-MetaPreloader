import asyncio
import contextvars
from datetime import datetime, timedelta
from enum import Enum
from functools import wraps
import inspect
import threading
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
import pytz

from app.api.endpoints.system import fetch_image
from app.chain.bangumi import BangumiChain
from app.chain.douban import DoubanChain
from app.chain.media import MediaChain
from app.chain.recommend import RecommendChain
from app.chain.tmdb import TmdbChain
from app.plugins import _PluginBase
from app.schemas.types import MediaSource, MediaType, NotificationType
from app.sdk.config import settings
from app.sdk.logging import logger

MAX_HISTORY = 20
MAX_DISCOVER_CACHE = 512

# Track one-time startup preload per container lifecycle and guard concurrent runs across reloads.
_STARTUP_TRIGGERED = False
_RUN_LOCK = threading.Lock()
_FAILSAFE_LOCK = threading.Lock()
_STRUCTURAL_ERRORS = (AttributeError, TypeError, ImportError)

# Reversible Discover TTL cache registry.
_ORIG_DISCOVER: Dict[str, Any] = {}
_DISCOVER_CACHE: Dict[Tuple[Any, ...], Tuple[float, Any]] = {}
_DISCOVER_CACHE_LOCK = threading.Lock()
_DISCOVER_TTL_SECONDS: int = 6 * 3600
_FORCE_REFRESH_DISCOVER: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "_FORCE_REFRESH_DISCOVER",
    default=False,
)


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


def _freeze_value(val: Any) -> Any:
    if isinstance(val, Enum):
        return val.value
    if isinstance(val, dict):
        return tuple(sorted((str(k), _freeze_value(v)) for k, v in val.items()))
    if isinstance(val, (list, tuple)):
        return tuple(_freeze_value(v) for v in val)
    if isinstance(val, set):
        return tuple(sorted(_freeze_value(v) for v in val))
    return val


def _build_discover_key(
    method_name: str,
    sig: inspect.Signature,
    chain_self: Any,
    args: Tuple[Any, ...],
    kwargs: Dict[str, Any],
) -> Tuple[Any, ...]:
    bound = sig.bind_partial(chain_self, *args, **kwargs)
    bound.apply_defaults()
    items = []
    for k, v in bound.arguments.items():
        if k == "self":
            continue
        items.append((k, _freeze_value(v)))
    return (method_name, tuple(items))


def _evict_discover_cache_if_needed(now: float) -> None:
    if len(_DISCOVER_CACHE) < MAX_DISCOVER_CACHE:
        return
    expired = [k for k, (exp, _) in _DISCOVER_CACHE.items() if now >= exp]
    for k in expired:
        _DISCOVER_CACHE.pop(k, None)
    if len(_DISCOVER_CACHE) >= MAX_DISCOVER_CACHE:
        oldest = sorted(_DISCOVER_CACHE.items(), key=lambda kv: kv[1][0])[: max(1, MAX_DISCOVER_CACHE // 4)]
        for k, _ in oldest:
            _DISCOVER_CACHE.pop(k, None)


def _unwrap_orig(fn: Any) -> Any:
    while getattr(fn, "_metapreloader_wrapped", False):
        nxt = getattr(fn, "__wrapped__", None)
        if nxt is None or nxt is fn:
            break
        fn = nxt
    return fn


def _capture_discover_originals() -> None:
    if "tmdb" not in _ORIG_DISCOVER:
        _ORIG_DISCOVER["tmdb"] = _unwrap_orig(TmdbChain.async_tmdb_discover)
    if "douban" not in _ORIG_DISCOVER:
        _ORIG_DISCOVER["douban"] = _unwrap_orig(DoubanChain.async_douban_discover)
    if "bangumi" not in _ORIG_DISCOVER:
        _ORIG_DISCOVER["bangumi"] = _unwrap_orig(BangumiChain.async_discover)


def _wrap_discover_method(
    method_name: str,
    orig: Callable[..., Awaitable[Any]],
    on_structural_error: Optional[Callable[[str], None]] = None,
) -> Callable[..., Awaitable[Any]]:
    sig = inspect.signature(orig)

    @wraps(orig)
    async def wrapper(chain_self: Any, *args: Any, **kwargs: Any) -> Any:
        try:
            key = _build_discover_key(method_name, sig, chain_self, args, kwargs)
            now = time.monotonic()
            if not _FORCE_REFRESH_DISCOVER.get():
                with _DISCOVER_CACHE_LOCK:
                    entry = _DISCOVER_CACHE.get(key)
                    if entry is not None:
                        exp, cached_val = entry
                        if now < exp:
                            return list(cached_val)
                        _DISCOVER_CACHE.pop(key, None)
        except _STRUCTURAL_ERRORS as err:
            if on_structural_error is not None:
                on_structural_error(f"探索快取鍵建置結構異常（{method_name}）：{err}")
            return await orig(chain_self, *args, **kwargs)

        result = await orig(chain_self, *args, **kwargs)
        try:
            if result:
                now_done = time.monotonic()
                with _DISCOVER_CACHE_LOCK:
                    _evict_discover_cache_if_needed(now_done)
                    _DISCOVER_CACHE[key] = (now_done + _DISCOVER_TTL_SECONDS, list(result))
        except _STRUCTURAL_ERRORS as err:
            if on_structural_error is not None:
                on_structural_error(f"探索快取寫入結構異常（{method_name}）：{err}")
        return result

    wrapper._metapreloader_wrapped = True  # type: ignore[attr-defined]
    return wrapper


class MetaPreloader(_PluginBase):
    # 插件名稱
    plugin_name = "中繼資料預載加速"
    # 插件描述
    plugin_desc = "啟動延遲與定時預載 TMDB／豆瓣／Bangumi 推薦與探索榜單、海報／橫幅圖片快取與媒體詳情，並為「探索」頁面加上快取加速。"
    # 插件圖標
    plugin_icon = "https://raw.githubusercontent.com/fAfaqewfqaf/MoviePilot-MetaPreloader/main/icons/metapreloader.png"
    # 插件版本
    plugin_version = "1.2.3"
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
    _enable_discover: bool = True
    _discover_cache_hours: int = 6
    _max_pages: int = 3
    _preload_images: bool = True
    _preload_backdrops: bool = True
    _preload_details: bool = True
    _max_details: int = 250
    _detail_delay_ms: int = 150

    _scheduler: Optional[BackgroundScheduler] = None
    _stop_event: Optional[threading.Event] = None
    _failsafe_tripped: bool = False

    def _trigger_failsafe(self, reason: str) -> None:
        with _FAILSAFE_LOCK:
            if self._failsafe_tripped:
                return
            self._failsafe_tripped = True

        logger.error(f"[中繼資料預載加速] {reason}，啟動 Fail-Safe 自動還原並關閉插件。")
        self.stop_service()
        self._enabled = False
        self._onlyonce = False
        try:
            self.update_config(self._current_config())
        except Exception as err:
            logger.error(f"[中繼資料預載加速] Fail-Safe 持久化開關狀態失敗：{err}")

        now_str = datetime.now(tz=pytz.timezone(settings.TZ)).strftime("%Y-%m-%d %H:%M:%S")
        self.save_data("last_error", f"{now_str}｜{reason}")
        try:
            self.post_message(
                mtype=NotificationType.Plugin,
                title=f"⚠️ {self.plugin_name} 已觸發 Fail-Safe 自動停用",
                text=(
                    f"原因：{reason}\n時間：{now_str}\n\n"
                    "已自動還原探索快取補丁並關閉插件，以保護 MoviePilot 本體正常運作。"
                    "請檢查版本相容性後再手動重新啟用。"
                ),
            )
        except Exception as err:
            logger.warning(f"[中繼資料預載加速] Fail-Safe 通知推播失敗：{err}")

    def init_plugin(self, config: Optional[dict] = None) -> None:
        global _STARTUP_TRIGGERED
        self.stop_service()
        stop_event = threading.Event()
        self._stop_event = stop_event

        if config is not None:
            self._enabled = bool(config.get("enabled", False))
            self._onlyonce = bool(config.get("onlyonce", False))
            self._run_on_startup = bool(config.get("run_on_startup", True))
            self._startup_delay = _clamp_int(config.get("startup_delay"), 60, 5, 600)
            self._cron = str(config.get("cron") or "0 */6 * * *").strip() or "0 */6 * * *"
            self._enable_tmdb = bool(config.get("enable_tmdb", True))
            self._enable_douban = bool(config.get("enable_douban", True))
            self._enable_bangumi = bool(config.get("enable_bangumi", True))
            self._enable_discover = bool(config.get("enable_discover", True))
            self._discover_cache_hours = _clamp_int(config.get("discover_cache_hours"), 6, 1, 48)
            self._max_pages = _clamp_int(config.get("max_pages"), 3, 1, 10)
            self._preload_images = bool(config.get("preload_images", True))
            self._preload_backdrops = bool(config.get("preload_backdrops", True))
            self._preload_details = bool(config.get("preload_details", True))
            self._max_details = _clamp_int(config.get("max_details"), 250, 0, 1000)
            self._detail_delay_ms = _clamp_int(config.get("detail_delay_ms"), 150, 0, 2000)

        if self._enabled:
            self._failsafe_tripped = False
            try:
                _capture_discover_originals()
                for k in ("tmdb", "douban", "bangumi"):
                    if not callable(_ORIG_DISCOVER.get(k)):
                        raise AttributeError(f"探索方法 {k} 不可用或非可呼叫物件")
            except Exception as err:
                self._trigger_failsafe(f"啟動檢查探索介面失敗（可能與 MoviePilot 版本不相容）：{err}")
                return

            if self._enable_discover:
                try:
                    self._apply_discover_cache_patch()
                except Exception as err:
                    self._trigger_failsafe(f"套用探索快取補丁失敗：{err}")
                    return
            else:
                with _DISCOVER_CACHE_LOCK:
                    _DISCOVER_CACHE.clear()
            self.save_data("last_error", "")
        else:
            try:
                _capture_discover_originals()
            except Exception:
                pass
            with _DISCOVER_CACHE_LOCK:
                _DISCOVER_CACHE.clear()

        if self._onlyonce:
            self._onlyonce = False
            _STARTUP_TRIGGERED = True
            self.update_config(self._current_config())
            if self._enabled:
                self._schedule_once(delay_seconds=2, trigger_label="手動立即執行", stop_event=stop_event)
            else:
                logger.info("[中繼資料預載加速] 插件目前未啟用，已重設「立即執行一次」並略過預載。")
        elif self._enabled and self._run_on_startup and not _STARTUP_TRIGGERED:
            _STARTUP_TRIGGERED = True
            self._schedule_once(delay_seconds=self._startup_delay, trigger_label="啟動延遲", stop_event=stop_event)

    def _apply_discover_cache_patch(self) -> None:
        global _DISCOVER_TTL_SECONDS
        _DISCOVER_TTL_SECONDS = self._discover_cache_hours * 3600
        on_err = self._trigger_failsafe
        TmdbChain.async_tmdb_discover = _wrap_discover_method("tmdb_discover", _ORIG_DISCOVER["tmdb"], on_err)
        DoubanChain.async_douban_discover = _wrap_discover_method("douban_discover", _ORIG_DISCOVER["douban"], on_err)
        BangumiChain.async_discover = _wrap_discover_method("bangumi_discover", _ORIG_DISCOVER["bangumi"], on_err)
        logger.info(f"[中繼資料預載加速] 已啟用「探索」頁面 TTL 快取（時效 {self._discover_cache_hours} 小時）。")

    def _restore_discover_cache_patch(self) -> None:
        if "tmdb" in _ORIG_DISCOVER:
            TmdbChain.async_tmdb_discover = _ORIG_DISCOVER["tmdb"]
        if "douban" in _ORIG_DISCOVER:
            DoubanChain.async_douban_discover = _ORIG_DISCOVER["douban"]
        if "bangumi" in _ORIG_DISCOVER:
            BangumiChain.async_discover = _ORIG_DISCOVER["bangumi"]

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
            "enable_discover": self._enable_discover,
            "discover_cache_hours": self._discover_cache_hours,
            "max_pages": self._max_pages,
            "preload_images": self._preload_images,
            "preload_backdrops": self._preload_backdrops,
            "preload_details": self._preload_details,
            "max_details": self._max_details,
            "detail_delay_ms": self._detail_delay_ms,
        }

    def _schedule_once(
        self,
        delay_seconds: int,
        trigger_label: str,
        stop_event: Optional[threading.Event] = None,
    ) -> None:
        tz = pytz.timezone(settings.TZ)
        self._scheduler = BackgroundScheduler(timezone=tz)
        run_at = datetime.now(tz=tz) + timedelta(seconds=delay_seconds)
        self._scheduler.add_job(
            func=self._run_preload,
            args=[trigger_label, stop_event],
            trigger="date",
            run_date=run_at,
            name=f"中繼資料預載（{trigger_label}）",
        )
        self._scheduler.start()
        logger.info(f"[中繼資料預載加速] 已排程於 {delay_seconds} 秒後執行（{trigger_label}）。")

    def _run_preload_cron(self) -> None:
        self._run_preload("定時排程", self._stop_event)

    def _run_preload(
        self,
        trigger_label: str = "定時排程",
        stop_event: Optional[threading.Event] = None,
    ) -> None:
        if not _RUN_LOCK.acquire(blocking=False):
            logger.info(f"[中繼資料預載加速] 已有預載任務正在執行，略過本次觸發（{trigger_label}）。")
            return
        try:
            asyncio.run(self._async_preload(trigger_label, stop_event))
        except Exception as e:
            logger.error(f"[中繼資料預載加速] 執行過程發生未預期錯誤：{e}")
        finally:
            _RUN_LOCK.release()

    def _build_list_tasks(
        self,
        chain: RecommendChain,
    ) -> List[Tuple[str, MediaSource, Callable[[int], Awaitable[Any]], bool]]:
        tasks: List[Tuple[str, MediaSource, Callable[[int], Awaitable[Any]], bool]] = []
        if self._enable_tmdb:
            tasks.extend(
                [
                    ("推薦｜TMDB 流行趨勢", MediaSource.TMDB, lambda p: chain.async_tmdb_trending(page=p), False),
                    ("推薦｜TMDB 熱門電影", MediaSource.TMDB, lambda p: chain.async_tmdb_movies(page=p), False),
                    ("推薦｜TMDB 熱門劇集", MediaSource.TMDB, lambda p: chain.async_tmdb_tvs(page=p), False),
                ]
            )
        if self._enable_douban:
            tasks.extend(
                [
                    ("推薦｜豆瓣正在熱映", MediaSource.Douban, lambda p: chain.async_douban_movie_showing(page=p), False),
                    ("推薦｜豆瓣熱門電影", MediaSource.Douban, lambda p: chain.async_douban_movie_hot(page=p), False),
                    ("推薦｜豆瓣熱門電視劇", MediaSource.Douban, lambda p: chain.async_douban_tv_hot(page=p), False),
                    ("推薦｜豆瓣華語口碑劇集榜", MediaSource.Douban, lambda p: chain.async_douban_tv_weekly_chinese(page=p), False),
                    ("推薦｜豆瓣全球口碑劇集榜", MediaSource.Douban, lambda p: chain.async_douban_tv_weekly_global(page=p), False),
                    ("推薦｜豆瓣熱門動畫", MediaSource.Douban, lambda p: chain.async_douban_tv_animation(page=p), False),
                    ("推薦｜豆瓣電影 Top250", MediaSource.Douban, lambda p: chain.async_douban_movie_top250(page=p), False),
                ]
            )
        if self._enable_bangumi:
            tasks.append(("推薦｜Bangumi 每日放送", MediaSource.Bangumi, lambda p: chain.async_bangumi_calendar(page=p), False))

        if self._enable_discover:
            tmdb_chain = TmdbChain()
            douban_chain = DoubanChain()
            bgm_chain = BangumiChain()
            if self._enable_tmdb:
                tasks.extend(
                    [
                        (
                            "探索｜TMDB 電影",
                            MediaSource.TMDB,
                            lambda p: tmdb_chain.async_tmdb_discover(
                                mtype=MediaType.MOVIE,
                                sort_by="popularity.desc",
                                with_genres="",
                                with_original_language="",
                                with_keywords="",
                                with_watch_providers="",
                                vote_average=0.0,
                                vote_count=0,
                                release_date="",
                                page=p,
                            ),
                            True,
                        ),
                        (
                            "探索｜TMDB 劇集",
                            MediaSource.TMDB,
                            lambda p: tmdb_chain.async_tmdb_discover(
                                mtype=MediaType.TV,
                                sort_by="popularity.desc",
                                with_genres="",
                                with_original_language="",
                                with_keywords="",
                                with_watch_providers="",
                                vote_average=0.0,
                                vote_count=0,
                                release_date="",
                                page=p,
                            ),
                            True,
                        ),
                    ]
                )
            if self._enable_douban:
                tasks.extend(
                    [
                        (
                            "探索｜豆瓣電影",
                            MediaSource.Douban,
                            lambda p: douban_chain.async_douban_discover(
                                mtype=MediaType.MOVIE,
                                sort="R",
                                tags="",
                                page=p,
                                count=30,
                            ),
                            True,
                        ),
                        (
                            "探索｜豆瓣劇集",
                            MediaSource.Douban,
                            lambda p: douban_chain.async_douban_discover(
                                mtype=MediaType.TV,
                                sort="R",
                                tags="",
                                page=p,
                                count=30,
                            ),
                            True,
                        ),
                    ]
                )
            if self._enable_bangumi:
                tasks.append(
                    (
                        "探索｜Bangumi 番劇",
                        MediaSource.Bangumi,
                        lambda p: bgm_chain.async_discover(
                            type=2,
                            cat=None,
                            sort="rank",
                            year=None,
                            limit=30,
                            offset=(p - 1) * 30,
                        ),
                        True,
                    )
                )
        return tasks

    def _stopped(self, stop_event: Optional[threading.Event] = None) -> bool:
        ev = stop_event if stop_event is not None else self._stop_event
        return ev is not None and ev.is_set()

    async def _warm_images(
        self,
        image_urls: List[str],
        stop_event: Optional[threading.Event] = None,
    ) -> Tuple[int, int]:
        sem = asyncio.Semaphore(6)
        ok_count = 0
        err_count = 0

        async def _fetch_one(url: str) -> None:
            nonlocal ok_count, err_count
            if self._stopped(stop_event):
                return
            async with sem:
                if self._stopped(stop_event):
                    return
                try:
                    resp = await fetch_image(url=url, use_cache=True)
                    if resp is not None:
                        ok_count += 1
                    else:
                        err_count += 1
                except Exception:
                    err_count += 1

        await asyncio.gather(*(_fetch_one(u) for u in image_urls), return_exceptions=True)
        return ok_count, err_count

    async def _warm_details(
        self,
        targets: List[Tuple[int, Optional[MediaType], MediaSource, str]],
        seen_backdrops: set[str],
        stop_event: Optional[threading.Event] = None,
    ) -> Tuple[int, int, int]:
        media_chain = MediaChain()
        targets_sorted = sorted(targets, key=lambda x: (x[0], x[3]))[: self._max_details]
        ok_count = 0
        err_count = 0
        extra_backdrops = 0
        delay_sec = self._detail_delay_ms / 1000.0

        for _, mtype, source, mid in targets_sorted:
            if self._stopped(stop_event):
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
                    if self._preload_backdrops and not self._stopped(stop_event):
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
            if delay_sec > 0 and not self._stopped(stop_event):
                await asyncio.sleep(delay_sec)
        return ok_count, err_count, extra_backdrops

    async def _async_preload(
        self,
        trigger_label: str,
        stop_event: Optional[threading.Event] = None,
    ) -> None:
        started = time.monotonic()
        try:
            chain = RecommendChain()
            list_tasks = self._build_list_tasks(chain)
        except _STRUCTURAL_ERRORS as err:
            self._trigger_failsafe(f"預載任務建置結構異常：{err}")
            return
        if not list_tasks:
            logger.warning("[中繼資料預載加速] 未啟用任何推薦或探索來源，略過預載。")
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

        for label, fallback_source, fn, is_discover in list_tasks:
            for page in range(1, self._max_pages + 1):
                if self._stopped(stop_event):
                    break
                tok = _FORCE_REFRESH_DISCOVER.set(is_discover)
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
                except _STRUCTURAL_ERRORS as e:
                    self._trigger_failsafe(f"預載《{label}》介面結構異常：{e}")
                    return
                except Exception as e:
                    lists_err += 1
                    logger.warning(f"[中繼資料預載加速] 預載《{label}》第 {page} 頁失敗：{e}")
                finally:
                    _FORCE_REFRESH_DISCOVER.reset(tok)
            if self._stopped(stop_event):
                break

        images_ok = 0
        if self._preload_images and poster_urls and not self._stopped(stop_event):
            images_ok, _ = await self._warm_images(poster_urls, stop_event)

        backdrops_ok = 0
        if self._preload_backdrops and backdrop_urls and not self._stopped(stop_event):
            backdrops_ok, _ = await self._warm_images(backdrop_urls, stop_event)

        details_ok = 0
        if self._preload_details and self._max_details > 0 and detail_targets and not self._stopped(stop_event):
            details_ok, _, extra_backdrops = await self._warm_details(detail_targets, seen_backdrops, stop_event)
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
                                    {"component": "VSwitch", "props": {"model": "enable_tmdb", "label": "預載 TMDB 來源"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "enable_douban", "label": "預載豆瓣來源"}}
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {"component": "VSwitch", "props": {"model": "enable_bangumi", "label": "預載 Bangumi 來源"}}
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
                                        "component": "VSwitch",
                                        "props": {"model": "enable_discover", "label": "預載並快取「探索」頁面"},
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
                                            "model": "discover_cache_hours",
                                            "label": "探索快取時效（1–48 小時）",
                                            "type": "number",
                                            "placeholder": "6",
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
                                            "text": "會在啟動延遲或排程時預熱「推薦」與「探索」榜單、海報／背景橫幅圖片快取及媒體詳情；開啟「探索」快取後，瀏覽探索與篩選頁面也會由快取即時回應。",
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
            "enable_discover": True,
            "discover_cache_hours": 6,
            "max_pages": 3,
            "preload_images": True,
            "preload_backdrops": True,
            "preload_details": True,
            "max_details": 250,
            "detail_delay_ms": 150,
        }

    def get_page(self) -> List[dict]:
        last_error = str(self.get_data("last_error") or "")
        history = self.get_data("history") or []
        if not isinstance(history, list):
            history = []

        if not self._enabled:
            status_text = "插件目前未啟用，不會自動預載或加速探索快取。"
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
            with _DISCOVER_CACHE_LOCK:
                cache_count = len(_DISCOVER_CACHE)
            discover_str = (
                f"開啟（快取 {self._discover_cache_hours} 小時，已快取 {cache_count} 組）"
                if self._enable_discover
                else "關閉"
            )
            status_text = (
                f"預載來源：{src_str}（各 {self._max_pages} 頁）｜"
                f"探索加速：{discover_str}｜"
                f"海報：{'開啟' if self._preload_images else '關閉'}｜"
                f"橫幅：{'開啟' if self._preload_backdrops else '關閉'}｜"
                f"詳情：{'上限 ' + str(self._max_details) + ' 筆' if self._preload_details else '關閉'}"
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

        content: List[dict] = []
        if last_error:
            content.append(
                {
                    "component": "VAlert",
                    "props": {
                        "type": "error",
                        "variant": "tonal",
                        "class": "mb-2",
                        "text": f"Fail-Safe 已觸發並自動關閉插件：{last_error}",
                    },
                }
            )
        content.append(
            {"component": "VAlert", "props": {"type": alert_type, "variant": "tonal", "text": status_text}}
        )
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
                                        {"component": "th", "props": {"class": "text-start ps-4"}, "text": "榜單（頁）"},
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
            self._restore_discover_cache_patch()
            if self._stop_event:
                self._stop_event.set()
            if self._scheduler:
                self._scheduler.remove_all_jobs()
                if self._scheduler.running:
                    self._scheduler.shutdown(wait=False)
                self._scheduler = None
        except Exception as e:
            logger.error(f"[中繼資料預載加速] 停止服務失敗：{e}")
