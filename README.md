# KSH-10-MTOffline · 台股離線日線資料庫

Public offline **daily stock-series dataset** and read-only progress monitor for **StockCalendar (股帳曆)** Market Track — **not** app source code.  
**股帳曆 Market Track 台股離線日線庫**：供 App Wi-Fi 下載離線補充包與抓取進度唯讀監控使用（不含 App 原始碼，非公開市場數據產品）。

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./docs/images/cover-dark.png">
    <source media="(prefers-color-scheme: light)" srcset="./docs/images/cover-light.png">
    <img src="./docs/images/cover-light.png" alt="KSH-10-MTOffline cover" width="100%">
  </picture>
</p>

## Endpoints & Companion App · 線上端點與主應用

- **Progress Monitor · 抓取進度監控**: [jimmy77733.github.io/KSH-10-MTOffline](https://jimmy77733.github.io/KSH-10-MTOffline/)
- **Manifest CDN**: `https://cdn.jsdelivr.net/gh/jimmy77733/KSH-10-MTOffline@main/manifest.json`
- **iOS App (股帳曆 StockCalendar)**: [App Store](https://apps.apple.com/tw/app/%E8%82%A1%E5%B8%B3%E6%9B%86/id6790064657)

## Sample Manifest Schema · 格式範例（`manifest.json`）

```json
{
  "version": "20270102-0927",
  "generatedAt": "2027-01-02T09:27:13+08:00",
  "totalEntries": 3360,
  "bundleZip": "mt_offline_bundle.zip",
  "entries": [
    {
      "id": "00400A",
      "latestDate": "2026-08-21",
      "path": "metrics/00400A.json",
      "bytes": 17718
    }
  ]
}
```

## Notes · 說明

- Verification report · 驗證紀錄：[`VERIFICATION.md`](./VERIFICATION.md)
- Contains public market-series metadata only — zero personal or account data（僅含公開日線資料，無任何個人或帳號資訊）.
