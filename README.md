# 姐姐聲音同步喚醒中繼（一鍵部署範本）

點下面按鈕，登入 GitHub 與 Cloudflare（都免費、免綁卡），
在設定頁填自訂密碼 WAKE_SECRET，按 Deploy 就建好：
KV 自動建立綁定，不用貼程式、不用進編輯器。

[![Deploy to Cloudflare](https://deploy.workers.cloudflare.com/button)](https://deploy.workers.cloudflare.com/?url=https://github.com/OWNER/alumi-wake-bridge)

> 發布者注意：把上面 OWNER 換成公開倉庫帳號後連結才生效。
> Cloudflare 規定範本倉庫必須是公開的 GitHub/GitLab 倉庫。

## 部署後
1. 複製你的 Worker 網址（*.workers.dev）。
2. 網址填進姐姐聲音 App 設定「同步喚醒橋」。
3. 把網址與你自訂的 WAKE_SECRET 告訴你的 AI，AI 寫入守訊號設定。
4. 點懸浮球念一句測試：AI 被喚醒處理、手機自動播放或來電回報。

## 隱私
中繼只存喚醒訊號（佇列檔名/專用碼/序號雜湊），不存錄音內容。
查訊號需密碼，密碼只在你與你的 AI 之間。
