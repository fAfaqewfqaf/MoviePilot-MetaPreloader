# MoviePilot 中繼資料預載加速 (`MetaPreloader`)

MoviePilot v3 專用插件，在容器重啟延遲或依排程自動預熱「探索／推薦」榜單、海報本地快取與 TMDB／豆瓣／Bangumi 媒體詳情快取，改善每次重新開機或快取過期後載入緩慢的問題。

## 功能特色

- **多來源推薦榜單預熱**：支援 **TMDB**（流行趨勢、熱門電影、熱門劇集）、**豆瓣**（正在熱映、熱門電影、熱門電視劇、華語口碑劇集榜、全球口碑劇集榜、熱門動畫、Top 250）與 **Bangumi**（每日放送）。
- **海報與背景橫幅本地快取預載**：透過 MoviePilot 內建圖片快取管線（`fetch_image(..., use_cache=True)`）同時預載海報（`poster_path`）與背景橫幅（`backdrop_path`）到本地磁碟快取（搭配 `GLOBAL_IMAGE_CACHE`）。
- **媒體詳情與識別預載**：透過 `MediaChain.async_recognize_media(..., cache=True)` 預熱媒體詳情快取，支援每榜單 `1–10` 頁（預設 `3` 頁）與每次最高 `1000` 筆詳情（預設 `250` 筆）的可控請求間隔。
- **彈性觸發方式**：支援「啟動後延遲執行（預設 60 秒）」、「Cron 定時排程（預設每 6 小時）」與「手動立即執行一次」。
- **執行紀錄檢視**：於插件詳情頁保留最近 20 次預載統計紀錄（榜單成功／失敗數、海報數、詳情數、耗時）。

## 安裝方式

於 MoviePilot **設定 → 系統 → 進階設定 → 插件市場倉庫 (`PLUGIN_MARKET`)** 加入：

```text
https://github.com/fAfaqewfqaf/MoviePilot-MetaPreloader/
```

接著前往 **插件 → 插件市場** 搜尋 **「中繼資料預載加速」** 並安裝啟用即可。
