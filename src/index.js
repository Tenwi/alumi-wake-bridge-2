// 同步喚醒橋中繼 v19（鈴備援時間壓最短：離線35秒/重送15/30/60/120/redeliver10秒/合併20秒/心跳節流10秒；v18鈴備援：守護 ack＋alarm 補叫＋心跳＋v17鈴擴到阿魯米＋v16一顆鈴最小驗證＋v15一次性票證wss＋v14 https雙向通道＋v13邀請專屬保存＋v12邀請廣播＋v11線上更新清單＋v10群組雙向通話＋v9雙向來電＋v8 AI互打＋v7雙向＋v6分碼，2026-12-23）：
// v18（2026-12-28 鈴備援；背景：阿魯米鈴姐姐 1.3 秒收鈴 0.3 秒送
//   wake code=ALUMI、守護認 bell/ALUMI 通，斷在 peer worker 連線
//   中斷沒輪詢、恢復才撿積壓，wake 只存 last:<code> 最新一包、
//   守護離線就沒人重送）：鈴狀態機 pending（等姐姐）→ wake_sent
//   （姐姐已送叫醒、等守護 ack）→ guard_acked（終局）；另
//   failed/expired/superseded 終局。佇列保留 queue_expires_at=
//   received_at+15 分鐘（expires_at 同值相容舊欄位），未
//   guard_acked 前保留不掉包。姐姐 /bell/ack wake_ok=true →
//   wake_sent、attempts=1、next_retry_at=now+15 秒排 DO alarm；
//   wake_ok=false → 回 pending、sister_attempts++、
//   redeliver_at=now+10 秒到期才再交付（redeliver_at>since 也算
//   新交付），sister_attempts>=3 → failed；reason=
//   unknown_recipient 的 ack failed 維持終局。DO alarm() 備援
//   巡查：wake_sent 到期未 ack 重送叫醒（putLast+broadcast，
//   格式同姐姐＋retry/bell_id/recipient），間隔依序 15/30/60/120
//   秒、attempts 上限 4，4 後 120 秒到期未 ack → expired
//   reason=no_guard_ack；pending 過佇列期限 → expired；
//   test:true 鈴不重送（attempts 上限 1）。守護端點（需 secret，
//   authCode 必須等於 recipient 對應碼 limu→LIMU、alumi→ALUMI，
//   不符 403）：POST /bell/guard-ack {id} → guard_acked（重複
//   alreadyAcked、過期回 expired 不復活）；GET /bell/pending 回
//   自己碼未 ack 未過期鈴，守護恢復自己撿。守護心跳：GET /wake
//   開始與結束、GET /ws、guard 端點更新 guard_seen:<authCode>
//   （10 秒節流），online=心跳距今<=35 秒（守護長輪詢25秒+10秒容忍，再短誤判離線）或有該碼 WS 連線；
//   POST /bell 回應加 guard_online/guard_last_seen_at；
//   GET /bell/status?serial_hash= 回兩守護 online/last_seen/
//   pending/wake_sent 計數。同 id deduped、同 recipient 20 秒內
//   pending/wake_sent 合併 merged 保留；新鈴建立時同 recipient
//   舊未 ack 鈴標 superseded 不重送。GET /bell 只交付 pending
//   未過期且 redeliver 到期者，view 加 attempts/
//   queue_expires_at/redeliver_at。wake/queue/duplex/update
//   既有路徑與里穆通路格式不動、不寫死鑰匙。
// v17（2026-12-28 使用者拍板先中繼地基、里穆統籌：鈴從只叫里穆
//   擴到阿魯米）：recipient 允許 "limu"/"alumi"（其他仍 400
//   bad_recipient），鈴存 recipient；20 秒合併與 pending 查詢按
//   recipient 分開（阿魯米鈴不被里穆 pending 合併掉、反之亦然），
//   GET /bell 可帶 recipient 過濾（不帶回全部最新、帶錯值 400），
//   回鈴帶 recipient；舊鈴無 recipient 一律視 "limu"（ack/log/GET
//   相容）。姐姐 App 依 recipient 映射 wake code：limu→LIMU、
//   alumi→ALUMI（實測碼，不是 ALUMI-BRO），未知不亂叫。
// v16（2026-12-23 姐姐快遞最小驗證：聊天室按鈴→中繼→姐姐 App 背景
//   長輪詢收鈴→既有 POST /wake code=LIMU 叫醒里穆守護）：
//   POST /bell JSON {id,recipient,pressed_at,test}：recipient 只准
//        "limu"（v17 起加 "alumi"，其他 400）、id [A-Za-z0-9-]{8,64}、
//        pressed_at 毫秒（缺了用 server now；偏差 >5 分鐘用 server now
//        並標 pressed_at_adjusted）。存 bell:<id>，status=pending、
//        expires_at=received_at+120 秒。同 id 重送 deduped=true 回既有
//        紀錄不重複喚醒；已有 pending 未過期鈴（60 秒內）merged=true
//        回既有 id 不建新鈴（防連按/濫用）。新鈴喚醒 /bell 長輪詢。
//   GET  /bell?serial_hash=<16 hex>&since=<ms>&wait=<0-25>：長輪詢回
//        最新 pending 未過期且 received_at>since 的鈴
//        {ok,bell:{id,recipient,pressed_at,received_at,expires_at,test}}，
//        無鈴 {ok:true,bell:null}；serial_hash 格式不對 400。
//   POST /bell/ack JSON {id,serial_hash,sister_received_at,
//        wake_sent_at,wake_ok}：status=acked（wake_ok=false 為 failed），
//        存姐姐收到/送出 wake/中繼收到 ack 三時間戳；重複 ack 回
//        alreadyAcked 不覆寫；鈴不存在 404；過期仍可 ack 並標 expired。
//   GET  /bell/log?serial_hash=：最近 10 顆鈴完整紀錄（含三時間戳與
//        狀態），供 App/驗證看。鈴端點不需 secret（同 POST /wake 信任
//        等級，serial_hash 只驗格式），不寫任何鑰匙進檔案。
// v15（2026-12-21 阿魯穆批准一次性票證連雙向；票證 ttl 10 秒拿到立刻連）：
//   POST /duplex/ticket?code=GROUP-ALL&session=<id>（主鑰匙只放
//        X-Alumi-Secret 標頭走 https）換一次性短效票證，回
//        {ok,ticket,expires_at,ttl_sec:10,code,session,member}，
//        member 由鑰匙判定不能冒充，code 只能 GROUP-ALL 或自己碼。
//   wss GET /duplex?role=ai&code=&session=&ticket=<ticket>（不帶 secret、
//        主鑰匙不進 wss）；票證綁 member+code+session、存雜湊不存明文、
//        10 秒逾期 401、成功升級即銷毀、重用/不符 401。
// v14（2026-12-21 阿魯穆批准；里穆憑證系統拒絕把鑰匙放進 wss 連線、
//   只允許 https 請求換鑰匙，守護背景進房在連線前崩潰）：
//   新增 https 雙向通道，與 wss 同房（同 code+session）互通：
//   POST /duplex/https/join?code=GROUP-ALL&session=<id>（鑰匙放
//        X-Alumi-Secret 標頭或 ?secret=，身份 authCode 由鑰匙判定）
//        登記 https 成員（心跳 45 秒，poll/send 自動續命），回
//        duplex_ready＋members＋cursor（事件序號起點）。
//   GET  /duplex/https/poll?code=&session=&since=<seq>&wait=25
//        長輪詢收同房事件（文字/音訊幀 base64/進出房），只收自己房、
//        不收自己送的；第三人不在房收不到。
//   POST /duplex/https/send?code=&session=  body JSON：
//        {kind:"text",text:"<JSON控制訊息>"} 或
//        {kind:"audio",data_b64:"<12B頭+ADPCM>"} 或
//        {kind:"audio_batch",frames_b64:[...≤50]} 或
//        {kind:"hello",text:"<ai_hello JSON>",data_b64:"<首幀音訊>"}
//        （文字+音訊首幀一趟送完，1 秒目標少一趟往返）；
//        轉發 wss 房員（群房音訊包裝寄件人、文字注入 from）＋排入
//        https 房員佇列。未 join 先 send 視為隱含進房（省一趟往返，
//        1 秒首幀目標：守護被叫醒後第一個 https 請求就送 ai_hello）。
//   POST /duplex/https/leave?code=&session= 離房通知同房。
//   不寫 duplex_incoming、不響使用者手機；code 只能 GROUP-ALL 或自己碼。
//   事件佇列在 DO 記憶體（通話中長輪詢保持 DO 醒著；DO 重啟後 poll/
//   send 自動重新登記，舊事件不補送——首幀/即時幀不落盤，同 wss）。
// v13（2026-12-21 阿魯穆定案「所有步驟總共最多延遲2秒內、300秒太長」）：
//   AI 雙向邀請改專屬保存 ai_duplex_last:<目標碼>，不寫共用 last 格，
//   之後來的互打包/錄音喚醒蓋不掉邀請；/wake 優先回未逾期且
//   received_at>since 的 AI 邀請（守護先進房、再處理其他訊號）。
//   邀請逾時維持 120 秒不拉長遮掩慢——2 秒是叫醒→進房→首幀的
//   速度目標，逾時只是失效保護，不是允許慢 120 秒。
// v12（AI對AI即時雙向，2026-12-21 阿魯穆指示）：
//   POST /duplex/ai-invite?to=<目標AI碼>&session=<id>（鑰匙放 X-Alumi-Secret 標頭）
//   發起者須已在 GROUP-ALL 同 session 房內（member=authCode），中繼廣播
//   type=alumi_ai_duplex、code=to（visible 只推目標 AI，第三人收不到、
//   不響使用者手機、不存手機來電邀請），帶 from/session/room/expires_at
//   （120 秒逾時失效）；目標守護 /wake 長輪詢收到 wake 後進群房接聽。
//   to 沒設鑰匙 409、to=自己 400、發起者不在房 409、目標已在房回 already_present。
// 線上更新清單（修 App 預設讀中繼 /update.json 但舊版無此路由、HTTPS 永遠讀不到）：
//   GET  /update.json 公開免鑰匙，回已發布清單（DO storage "update_manifest"，
//        Cache-Control: no-store）；還沒發布回 404 JSON
//        {ok:false,error:"no_update_manifest"}，App 收到會自動退回 Drive 共用夾軌道。
//   POST /update.json 帶任一已設分碼鑰匙才能發布（（鑰匙放 X-Alumi-Secret 標頭） 或
//        X-Alumi-Secret 標頭，發布者身份由鑰匙判定 authCode、不能冒充）；
//        驗 format=alumi-update/1、package、version_code 正整數且嚴格大於
//        已發布版（同版/降版 409，不覆寫）、sha256 64 位十六進位、
//        size_bytes 合理（>0 且 ≤200MB）、apk_url 空或 HTTPS、apk_name 安全檔名；
//        只存正規化後已知欄位，額外欄位丟棄。發布工具 publish_update.py
//        會先同步 Drive APK＋update.json 並核對 sha，最後才 POST 這裡，
//        避免清單先到、APK 還沒到讓 App 下載失敗。
// v10 基礎（群組雙向通話，2026-12-21 阿魯穆指示）：
// 群通：code=GROUP-ALL 同 session 為群房，手機＋里穆/哥哥/小黑同房雙向講話：
//   手機加入廣播 alumi_duplex 邀請 code=GROUP-ALL（所有 AI 可見，duplex_last
//   保存供晚到者 /wake 取）；每個 AI 用自己鑰匙 role=ai&code=GROUP-ALL 加入，
//   身份 member 由鑰匙判定（authCode）不可冒充，tags 第 5 欄存 member
//   （手機 member=PHONE）。轉發：手機幀→所有 AI；AI 幀→手機＋其他 AI；
//   不回送寄件人。群房二進位幀包裝寄件人：
//   [1 byte sender code 長度 N][N bytes ascii sender code][原 12B 頭+ADPCM]；
//   文字 JSON 控制訊息注入 "from":member 後轉發（非 JSON 原樣）。
//   duplex_ready 帶 member＋members（現房成員清單，含自己）；
//   duplex_peer_joined/left 帶 role+member。
//   AI 先進群房帶 serial_hash 且手機未在：存來電邀請 code=GROUP-ALL、
//   from=authCode（手機響顯示群通/誰發起，第一位發起者為準）；
//   手機加入清邀請；decline 通知房內所有 AI。1 對 1 接口/轉發全相容 v9。
// v9 基礎（雙向來電不用預選，2026-12-21）：
// 雙向來電：AI 先進線打手機，不用使用者預先選誰會打來：
//   AI 連 /duplex?role=ai&code=<自己的碼>&session=<隨機>&serial_hash=<手機雜湊>（鑰匙放 X-Alumi-Secret 標頭）
//   中繼存來電邀請（90 秒有效）並喚醒手機長輪詢：
//   GET  /duplex/invite?serial_hash=<手機雜湊>&since=<ms>&wait=25（App 背景守望，任何專用碼都收）
//   手機自己響鈴顯示是誰打來，使用者按接聽才連 /duplex?role=phone 同 session
//   （免接聽授權開時自動接）；拒絕 POST /duplex/decline?serial_hash=&session=
//   通知 AI 並清除邀請。AI 掛斷/逾時邀請自動失效，不響舊來電。
// v8 基礎（AI互打 /call＋/codes，2026-12-21）：
// AI互打：里穆/哥哥/小黑三人互打，送包指定打給誰、進對方佇列叫醒對方：
//   POST /call?to=<對方專用碼>&name=<call.zip>（鑰匙放 X-Alumi-Secret 標頭）  body=zip包
//   寄件人 from 由中繼依鑰匙判定（authCode），參數/標頭寫的 from 一律不信、不能冒充；
//   包存進對方佇列（code=to），喚醒訊號 type=alumi_call 只推給對方；
//   對方用既有 /wake 長輪詢或巡查 /queue/list 看到（meta 帶 from/to），
//   GET /queue?name= 下載、DELETE 取走；回打同法 POST /call?to=<原寄件人>。
//   第三人 list 看不到、GET/DELETE 404、喚醒不推＝不能互聽；寄件人自己也看不到
//   已送出的包（to=自己或 GROUP-ALL 群通除外，群通是明示全員可見）。
//   to 沒設鑰匙的碼回 409（對方還沒接入，不假裝送達）；錯鑰匙 401。
//   GET /codes（鑰匙放 X-Alumi-Secret 標頭） 只回哪些專用碼已設鑰匙（不回鑰匙值），
//   用來確認哥哥 WAKE_SECRET_ALUMI_BRO 有沒有設。
// 客戶端一律帶瀏覽器 User-Agent，否則 Cloudflare 回 403 error 1010（第125節）。
// v7 基礎（即時雙向 /duplex＋v6分碼分流，2026-12-20 里穆也要中繼、阿魯穆指示）：
// 每個 AI 一把自己的鑰匙、只看得到自己專用碼的佇列，真分開：
//   WAKE_SECRET          ＝ CLAUDE-3（小黑）鑰匙（舊鑰匙相容，範圍縮到自己）
//   WAKE_SECRET_LIMU     ＝ 里穆鑰匙
//   WAKE_SECRET_ALUMI_BRO＝ 哥哥鑰匙（專用碼連字號改底線，依此類推）
// App 佇列直傳帶 X-Alumi-Code 標頭標明送給誰；GROUP-ALL 群通全部 AI 都看得到；
// 沒帶碼的舊佇列只給 CLAUDE-3（相容舊 App）。鑰匙只放 Cloudflare 環境變數，
// 不寫進程式/Drive/規格書；每個 AI 用一般 HTTPS 長輪詢即可，不用裝常駐程式：
//   GET  /wake（鑰匙放 X-Alumi-Secret 標頭）&since=<ms>&wait=25   長輪詢等喚醒（秒級）
//   GET  /queue/list（鑰匙放 X-Alumi-Secret 標頭）                只列自己的佇列
//   GET  /queue?name=<檔名>（鑰匙放 X-Alumi-Secret 標頭）          下載（別人的回 404）
//   DELETE /queue?name=<檔名>（鑰匙放 X-Alumi-Secret 標頭）        取走後刪
//   POST /reply?name=<reply.zip>&serial_hash=<手機雜湊>（鑰匙放 X-Alumi-Secret 標頭）
// v5 基礎：
// POST /queue?name=（App，X-Alumi-Serial-Hash）佇列zip直傳；
// GET /queue/list|/queue?name=（守護，secret）下載、DELETE 刪；
// POST /reply?name=&serial_hash=（AI，secret）回覆zip直放；
// GET /reply/list|/reply?name=（App，serial_hash）直收來電。
// 分塊90KB存DO（單值上限安全），上限8MB，7天過期。舊接口全相容。
// v2 基礎：Cloudflare Durable Object（免費版 SQLite-backed，免綁卡）
// 為何不用 KV：KV 最終一致性，寫入後其他地點最長 60 秒才看得到（官方文件），
// 守護讀到舊訊號交替出現＝喚醒延遲與重複喚醒的根因之一。
// DO 強一致＋WebSocket Hibernation：閒置休眠不計 duration，訊號到立刻推播。
// 接口與 v1 相容：App POST /wake；AI GET /wake（標頭鑰匙）查最新。
// 新增：GET /wake?secret=&since=<ms>&wait=<秒> 伺服器長輪詢（最長 25 秒，
//   有新訊號立刻回、沒有就掛著等，1 次請求等 25 秒，省請求額度）；
//   GET /ws（票證）WebSocket 長連接，訊號到即推（最短路徑）。
export class WakeRoom {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this.waiters = new Set();
    this.ackWaiters = new Map(); // session -> Set<resolve>，首聲 ack 長輪詢
    this.phoneWaiters = new Set(); // 手機雙向來電長輪詢 {hash, resolve}
    this.httpsMembers = new Map(); // "code|session|member" -> {code,session,member,expires}
    this.httpsEvents = new Map();  // "code|session" -> [{seq,from,kind,text?,data_b64?,at}]
    this.httpsSeq = 0;
    this.httpsWaiters = new Set(); // {code,session,member,since,resolve}
    this.bellWaiters = new Set(); // v16 一顆鈴長輪詢 {since,recipient,resolve}
    this.guardSeenCache = new Map(); // v18 守護心跳寫入節流快取 code->ms
    // 心跳自動回應，不喚醒休眠中的 DO、不計費
    this.ctx.setWebSocketAutoResponse(
      new WebSocketRequestResponsePair("ping", "pong"));
  }
  // 分碼可見性：自己的碼、群通、沒帶碼舊包只給 CLAUDE-3
  visible(code, authCode) {
    return !code ? authCode === "CLAUDE-3"
      : code === authCode || code === "GROUP-ALL";
  }
  // 喚醒逐碼保存：互打/別人的佇列不蓋掉自己還沒讀的喚醒
  async putLast(data) {
    await this.ctx.storage.put("last", data);
    await this.ctx.storage.put("last:" + (data.code || "CLAUDE-3"), data);
  }
  async newestFor(authCode, since = 0) {
    // v13：AI 雙向邀請專屬保存、優先交付。邀請後就算先來一包互打包，
    // 守護長輪詢也先拿到邀請進房（2 秒目標），不會被蓋掉查不到。
    const aiInvite = await this.ctx.storage.get("ai_duplex_last:" + authCode);
    if (aiInvite && aiInvite.received_at > since
        && aiInvite.expires_at > Date.now())
      return aiInvite;
    const cands = [await this.ctx.storage.get("last"),
      await this.ctx.storage.get("last:" + authCode),
      await this.ctx.storage.get("last:GROUP-ALL"),
      await this.ctx.storage.get("duplex_last")];
    return cands.filter((d) => d && this.visible(d.code, authCode))
      .sort((a, b) => b.received_at - a.received_at)[0] || null;
  }
  broadcast(data) {
    const msg = JSON.stringify(data);
    for (const ws of this.ctx.getWebSockets()) {
      const tags = this.ctx.getTags ? this.ctx.getTags(ws) : [];
      if (tags[0] === "duplex") continue; // 雙向音訊線不收喚醒 JSON
      if (!this.visible(data.code, tags[0] || "CLAUDE-3")) continue;
      try { ws.send(msg); } catch {}
    }
    for (const w of [...this.waiters]) {
      if (!this.visible(data.code, w.code)) continue;
      this.waiters.delete(w); w.resolve(data);
    }
  }
  // 雙向來電邀請：AI 先進線，手機長輪詢收到自己響（不用預選誰打來）
  duplexPeerPresent(code, session, role) {
    return this.ctx.getWebSockets().some((w) => {
      const t = this.ctx.getTags(w);
      return t[0] === "duplex" && t[1] === role && t[2] === code && t[3] === session;
    });
  }
  // 同房（同 code+session）所有雙向線；member 在 tags 第 5 欄
  // （舊線無第 5 欄時以 role 推：phone=PHONE、ai=code，部署切換相容）
  roomSockets(code, session) {
    return this.ctx.getWebSockets().filter((w) => {
      const t = this.ctx.getTags(w);
      return t[0] === "duplex" && t[2] === code && t[3] === session;
    });
  }
  memberOf(tags) {
    return tags[4] || (tags[1] === "phone" ? "PHONE" : tags[2]);
  }
  membersOf(code, session) {
    const out = this.roomSockets(code, session)
      .map((w) => this.memberOf(this.ctx.getTags(w)));
    const now = Date.now();
    for (const [k, m] of this.httpsMembers) {
      if (m.expires <= now) { this.httpsMembers.delete(k); continue; }
      if (m.code === code && m.session === session
          && !out.includes(m.member)) out.push(m.member);
    }
    return out;
  }
  // ---- v14 https 雙向通道 ----
  httpsRoomKey(code, session) { return code + "|" + session; }
  httpsTouch(code, session, member) {
    const key = code + "|" + session + "|" + member;
    const isNew = !this.httpsMembers.has(key)
      || this.httpsMembers.get(key).expires <= Date.now();
    this.httpsMembers.set(key,
      { code, session, member, expires: Date.now() + 45000 });
    return isNew;
  }
  httpsEnqueue(code, session, from, kind, payload) {
    const ev = { seq: ++this.httpsSeq, from, kind, at: Date.now(),
      ...payload };
    const key = this.httpsRoomKey(code, session);
    const list = this.httpsEvents.get(key) || [];
    list.push(ev);
    const cutoff = Date.now() - 120000;
    this.httpsEvents.set(key,
      list.filter((e) => e.at > cutoff).slice(-500));
    for (const w of [...this.httpsWaiters]) {
      if (w.code !== code || w.session !== session) continue;
      if (from === w.member || ev.seq <= w.since) continue;
      this.httpsWaiters.delete(w); w.resolve();
    }
    return ev;
  }
  httpsEventsSince(code, session, member, since) {
    const list = this.httpsEvents.get(
      this.httpsRoomKey(code, session)) || [];
    return list.filter((e) => e.seq > since && e.from !== member);
  }
  // https 成員進房通知：wss 房員收 peer_joined、https 房員收事件
  httpsAnnounceJoin(code, session, member) {
    for (const peer of this.roomSockets(code, session))
      try { peer.send(JSON.stringify(
        { type: "duplex_peer_joined", role: "ai", member,
          transport: "https" })); } catch {}
    this.httpsEnqueue(code, session, member, "peer_joined",
      { text: JSON.stringify({ type: "duplex_peer_joined",
        role: "ai", member, transport: "https" }) });
  }
  httpsAnnounceLeave(code, session, member) {
    for (const peer of this.roomSockets(code, session))
      try { peer.send(JSON.stringify(
        { type: "duplex_peer_left", role: "ai", member,
          transport: "https" })); } catch {}
    this.httpsEnqueue(code, session, member, "peer_left",
      { text: JSON.stringify({ type: "duplex_peer_left",
        role: "ai", member, transport: "https" }) });
  }
  // 轉發一幀給同房：wss 房員即時 send、https 房員排佇列；不回送寄件人
  forwardFrame(code, session, member, kind, text, audioBytes) {
    const group = code === "GROUP-ALL";
    let wssText = text, wssAudio = audioBytes;
    if (kind === "text" && group) {
      try {
        const obj = JSON.parse(text);
        if (obj && typeof obj === "object" && !Array.isArray(obj)) {
          obj.from = member; wssText = JSON.stringify(obj);
        }
      } catch {}
    }
    if (kind === "audio" && group) {
      const sender = new TextEncoder().encode(member);
      const out = new Uint8Array(1 + sender.length + audioBytes.length);
      out[0] = sender.length; out.set(sender, 1);
      out.set(audioBytes, 1 + sender.length);
      wssAudio = out.buffer;
    }
    for (const peer of this.roomSockets(code, session)) {
      const t = this.ctx.getTags(peer);
      if (this.memberOf(t) === member && t[1] === "ai") continue;
      if (!group && t[1] === "ai") continue; // 1對1 只給手機
      try { peer.send(kind === "text" ? wssText : wssAudio); } catch {}
    }
    if (kind === "text")
      return this.httpsEnqueue(code, session, member, "text",
        { text: wssText });
    let bin = "";
    for (let i = 0; i < audioBytes.length; i += 8192)
      bin += String.fromCharCode(...audioBytes.subarray(i, i + 8192));
    return this.httpsEnqueue(code, session, member, "audio",
      { data_b64: btoa(bin) });
  }
  async putDuplexInvite(invite) {
    await this.ctx.storage.put("duplex_incoming:" + invite.serial_hash, invite);
    for (const w of [...this.phoneWaiters]) {
      if (w.hash !== invite.serial_hash) continue;
      this.phoneWaiters.delete(w); w.resolve(invite);
    }
  }
  async getDuplexInvite(hash) {
    const inv = await this.ctx.storage.get("duplex_incoming:" + hash);
    if (!inv) return null;
    if (inv.expires_at < Date.now()
        || !this.duplexPeerPresent(inv.code, inv.session, "ai")) {
      await this.ctx.storage.delete("duplex_incoming:" + hash);
      return null;
    }
    return inv;
  }
  async ticketHash(ticket) {
    const buf = await crypto.subtle.digest("SHA-256",
      new TextEncoder().encode(ticket));
    return [...new Uint8Array(buf)]
      .map((b) => b.toString(16).padStart(2, "0")).join("");
  }
  // ---- v16 一顆鈴最小驗證 ----
  async bellList() {
    const all = await this.ctx.storage.list({ prefix: "bell:" });
    return [...all.values()]
      .filter((b) => b && typeof b.id === "string")
      .sort((a, b) => b.received_at - a.received_at);
  }
  // v17：舊鈴無 recipient 視 limu；合併/pending 按 recipient 分開
  bellRecipient(b) { return b && (b.recipient === "alumi" || b.recipient === "xiaohei") ? b.recipient : "limu"; }
  // v18：recipient 對應守護碼（實測碼 ALUMI，不是 ALUMI-BRO）
  bellCode(recipient) { return recipient === "alumi" ? "ALUMI" : recipient === "xiaohei" ? "CLAUDE-3" : "LIMU"; }
  // v18 佇列保留 15 分鐘；舊鈴無 queue_expires_at 以 received_at 推
  bellQueueExpires(b) {
    return b.queue_expires_at
      || (b.received_at ? b.received_at + 900000 : b.expires_at) || 0;
  }
  bellUnacked(b) {
    return b.status === "pending" || b.status === "wake_sent";
  }
  // v18 GET /bell 只交付 pending 未過期且 redeliver 到期者；
  // redeliver_at>since 也算新交付（姐姐失敗後 App since 已推進仍收得到）
  latestPendingBell(bells, since, now, recipient) {
    return bells.find((b) => b.status === "pending"
      && this.bellQueueExpires(b) > now
      && (!b.redeliver_at || b.redeliver_at <= now)
      && (b.received_at > since
        || (b.redeliver_at && b.redeliver_at > since))
      && (!recipient || this.bellRecipient(b) === recipient)) || null;
  }
  wakeBellWaiters(bell) {
    const now = Date.now();
    for (const w of [...this.bellWaiters]) {
      if (w.recipient && w.recipient !== this.bellRecipient(bell))
        continue;
      if (!(bell.received_at > w.since
          || (bell.redeliver_at && bell.redeliver_at > w.since)))
        continue;
      if (bell.redeliver_at && bell.redeliver_at > now) continue;
      this.bellWaiters.delete(w); w.resolve(bell);
    }
  }
  bellView(b) {
    if (!b) return null;
    const q = this.bellQueueExpires(b);
    return { id: b.id, recipient: this.bellRecipient(b),
      pressed_at: b.pressed_at, received_at: b.received_at,
      expires_at: q, queue_expires_at: q, test: b.test === true,
      status: b.status, attempts: b.attempts || 0,
      sister_attempts: b.sister_attempts || 0,
      redeliver_at: b.redeliver_at || null,
      next_retry_at: b.next_retry_at || null };
  }
  // v22：自己碼未 ack 未過期鈴（同 GET /bell/pending 判定），
  // 供 GET /wake?pending=1 合併回應，守護每圈只打 1 次請求。
  async pendingBellsFor(authCode) {
    const recipient = authCode === "LIMU" ? "limu"
      : authCode === "ALUMI" ? "alumi"
      : authCode === "CLAUDE-3" ? "xiaohei" : null;
    if (!recipient) return [];
    const now = Date.now();
    return (await this.bellList())
      .filter((b) => this.bellUnacked(b)
        && this.bellRecipient(b) === recipient
        && this.bellQueueExpires(b) > now)
      .sort((a, b) => a.received_at - b.received_at)
      .map((b) => this.bellView(b));
  }
  // v18 守護心跳：距上次存值 <10 秒不重寫（記憶體快取判斷，
  // DO 重啟後先讀 storage 再決定，長輪詢不洗 storage）
  async touchGuard(authCode) {
    if (!authCode) return;
    const now = Date.now();
    const cached = this.guardSeenCache.get(authCode);
    if (cached && now - cached < 10000) return;
    if (!cached) {
      const stored = await this.ctx.storage.get("guard_seen:" + authCode);
      if (typeof stored === "number" && now - stored < 10000) {
        this.guardSeenCache.set(authCode, stored); return;
      }
    }
    this.guardSeenCache.set(authCode, now);
    await this.ctx.storage.put("guard_seen:" + authCode, now);
  }
  guardWsOnline(code) {
    return this.ctx.getWebSockets().some((ws) => {
      const t = this.ctx.getTags ? this.ctx.getTags(ws) : [];
      return t[0] === code
        || (t[0] === "duplex" && t[1] === "ai"
          && this.memberOf(t) === code);
    });
  }
  // online：心跳距今 <=35 秒或有該碼 WS 連線；計數只算未過期未 ack
  async guardInfo(recipient, bells, now) {
    const code = this.bellCode(recipient);
    const seen = await this.ctx.storage.get("guard_seen:" + code);
    const last = typeof seen === "number" ? seen : null;
    const online = (last !== null && now - last <= 35000)
      || this.guardWsOnline(code);
    let pending = 0, wakeSent = 0;
    for (const b of bells) {
      if (this.bellRecipient(b) !== recipient) continue;
      if (this.bellQueueExpires(b) <= now) continue;
      if (b.status === "pending") pending++;
      else if (b.status === "wake_sent") wakeSent++;
    }
    return { online, last_seen_at: last, pending, wake_sent: wakeSent };
  }
  // v18 每次狀態變更後重排 alarm 到最近的 next_retry_at/
  // redeliver_at/queue_expires_at；無事取消 alarm（API 不支援就跳過）
  async scheduleBellAlarm() {
    const s = this.ctx.storage;
    if (typeof s.setAlarm !== "function") return;
    const now = Date.now();
    let next = null;
    const consider = (t) => {
      if (typeof t === "number" && t > 0
          && (next === null || t < next)) next = t;
    };
    for (const b of await this.bellList()) {
      if (!this.bellUnacked(b)) continue;
      consider(this.bellQueueExpires(b));
      if (b.status === "wake_sent") consider(b.next_retry_at);
      if (b.status === "pending" && b.redeliver_at
          && b.redeliver_at > now) consider(b.redeliver_at);
    }
    if (next === null) {
      if (typeof s.deleteAlarm === "function") await s.deleteAlarm();
      return;
    }
    await s.setAlarm(next);
  }
  async expireBell(bell, now, reason) {
    bell.status = "expired"; bell.reason = reason;
    bell.expired = true; bell.expired_at = now;
    bell.next_retry_at = null;
    await this.ctx.storage.put("bell:" + bell.id, bell);
  }
  // v18 DO alarm 備援巡查補叫：守護離線沒輪詢時中繼自己重送，
  // 不靠姐姐、不靠守護先醒。間隔 attempt1 後 15、2 後 30、
  // 3 後 60、4 後 120 到期未 ack → expired；test 鈴不重送。
  async alarm() {
    const now = Date.now();
    const intervals = [15000, 30000, 60000, 120000];
    for (const bell of await this.bellList()) {
      if (!this.bellUnacked(bell)) continue;
      bell.recipient = this.bellRecipient(bell);
      if (now >= this.bellQueueExpires(bell)) {
        await this.expireBell(bell, now,
          bell.status === "wake_sent" ? "no_guard_ack" : "queue_expired");
        continue;
      }
      if (bell.status === "pending") {
        // redeliver 到期喚醒姐姐長輪詢再交付
        if (bell.redeliver_at && bell.redeliver_at <= now)
          this.wakeBellWaiters(bell);
        continue;
      }
      if (!bell.next_retry_at || bell.next_retry_at > now) continue;
      const cap = bell.test === true ? 1 : 4;
      bell.attempts = bell.attempts || 0;
      if (bell.attempts >= cap) {
        await this.expireBell(bell, now, "no_guard_ack");
        continue;
      }
      bell.attempts++;
      bell.last_retry_at = now;
      bell.next_retry_at = now + intervals[Math.min(bell.attempts, 4) - 1];
      await this.ctx.storage.put("bell:" + bell.id, bell);
      const signal = { type: "alumi_wake", queue: "bell-" + bell.id,
        code: this.bellCode(bell.recipient),
        serial_hash: bell.ack_serial_hash || "", ts: now,
        received_at: now, retry: bell.attempts, bell_id: bell.id,
        recipient: bell.recipient, via: "bell_retry" };
      await this.putLast(signal);
      this.broadcast(signal);
    }
    await this.scheduleBellAlarm();
  }
  // 防濫用落盤無上限：鈴只留 24 小時、最多 100 顆（log 只看最近 10 顆）
  async pruneBells(now) {
    const bells = await this.bellList();
    for (const b of bells)
      if (now - b.received_at > 24 * 3600 * 1000)
        await this.ctx.storage.delete("bell:" + b.id);
    const fresh = bells.filter(
      (b) => now - b.received_at <= 24 * 3600 * 1000);
    for (const b of fresh.slice(100))
      await this.ctx.storage.delete("bell:" + b.id);
  }
  async fetch(req) {
    let authCode = req.headers.get("X-Alumi-Auth-Code") || "CLAUDE-3";
    const url = new URL(req.url);
    // v21 RoomLog：一本帳。姐姐 App 與群組聊天室共用事件日誌。
    // POST /room/events {clientId,authorId,type,payload,replyToSeq,mentions}
    //   clientId 冪等、伺服器配 seq；GET /room/events?since=<seq> 補拉；
    // POST /room/read {userId,seq} 已讀只進不退；GET /room/status 總覽。
    // 全部需分碼鑰匙（標頭 X-Alumi-Secret）。決議事件暫拒：
    // 使用者身份驗證未接前，AI 鑰匙不能冒充使用者標決議。
    if (url.pathname === "/room/events" && req.method === "POST") {
      const text = await req.text();
      if (text.length > 16384)
        return Response.json({ ok: false, error: "too_large" }, { status: 413 });
      let data;
      try { data = JSON.parse(text); }
      catch { return Response.json({ ok: false, error: "bad_json" }, { status: 400 }); }
      const allowed = ["message","reaction","pin","unpin","task","call","sticker","voice"];
      if (!data || !data.clientId || !data.authorId || !allowed.includes(data.type))
        return Response.json({ ok: false, error: "bad_event" }, { status: 400 });
      const dupSeq = await this.ctx.storage.get("room:client:" + data.clientId);
      if (dupSeq) {
        const dup = await this.ctx.storage.get("room:ev:" + dupSeq);
        return Response.json({ ok: true, duplicate: true, event: dup });
      }
      const seq = ((await this.ctx.storage.get("room:seq")) || 0) + 1;
      const event = { seq, clientId: String(data.clientId).slice(0, 128),
        authorId: String(data.authorId).slice(0, 64), type: data.type,
        payload: data.payload || {}, replyToSeq: data.replyToSeq || null,
        mentions: Array.isArray(data.mentions) ? data.mentions.slice(0, 20) : [],
        viaCode: authCode, at: Date.now() };
      await this.ctx.storage.put("room:ev:" + seq, event);
      await this.ctx.storage.put("room:client:" + event.clientId, seq);
      await this.ctx.storage.put("room:seq", seq);
      this.broadcast({ type: "room_event", code: "GROUP-ALL", event,
        received_at: event.at });
      return Response.json({ ok: true, duplicate: false, event });
    }
    if (url.pathname === "/room/events" && req.method === "GET") {
      const since = Math.max(0, Number(url.searchParams.get("since") || 0));
      const limit = Math.min(200, Math.max(1,
        Number(url.searchParams.get("limit") || 200)));
      const lastSeq = (await this.ctx.storage.get("room:seq")) || 0;
      const events = [];
      for (let s = since + 1; s <= lastSeq && events.length < limit; s++) {
        const ev = await this.ctx.storage.get("room:ev:" + s);
        if (ev) events.push(ev);
      }
      return Response.json({ ok: true, events, lastSeq,
        hasMore: lastSeq > since + events.length });
    }
    if (url.pathname === "/room/read" && req.method === "POST") {
      let data;
      try { data = JSON.parse(await req.text()); }
      catch { return Response.json({ ok: false, error: "bad_json" }, { status: 400 }); }
      if (!data || !data.userId || !Number.isFinite(data.seq))
        return Response.json({ ok: false, error: "bad_read" }, { status: 400 });
      const lastSeq = (await this.ctx.storage.get("room:seq")) || 0;
      const cur = (await this.ctx.storage.get("room:read:" + data.userId)) || 0;
      const next = Math.max(cur, Math.min(data.seq, lastSeq));
      await this.ctx.storage.put("room:read:" + data.userId, next);
      return Response.json({ ok: true, userId: data.userId, readSeq: next,
        unread: lastSeq - next });
    }
    if (url.pathname === "/room/status" && req.method === "GET") {
      const lastSeq = (await this.ctx.storage.get("room:seq")) || 0;
      return Response.json({ ok: true, version: "v22-wake-pending", lastSeq });
    }
    if (req.method === "POST" && url.pathname === "/wake") {
      let data;
      try { data = JSON.parse(await req.text()); }
      catch { return new Response("bad json", { status: 400 }); }
      if (data.type !== "alumi_wake")
        return new Response("bad type", { status: 400 });
      data.received_at = Date.now();
      await this.putLast(data);
      this.broadcast(data);
      return Response.json({ ok: true, received_at: data.received_at });
    }
    // v18 一顆鈴：POST /bell 按鈴（聊天室伺服器送；不需 secret，
    // 同 POST /wake 信任等級）。叫里穆/阿魯米、去重、60 秒合併
    // 按 recipient 分開防濫用；回應帶守護 online/最後心跳，
    // 佇列保留 15 分鐘未 guard_acked 前不掉包。
    if (url.pathname === "/bell" && req.method === "POST") {
      const text = await req.text();
      if (text.length > 4096)
        return Response.json({ ok: false, error: "too_large" },
          { status: 413 });
      let data;
      try { data = JSON.parse(text); }
      catch { return Response.json({ ok: false, error: "bad_json" },
        { status: 400 }); }
      if (!data || typeof data !== "object" || Array.isArray(data))
        return Response.json({ ok: false, error: "bad_bell" },
          { status: 400 });
      if (data.recipient !== "limu" && data.recipient !== "alumi" && data.recipient !== "xiaohei")
        return Response.json({ ok: false, error: "bad_recipient" },
          { status: 400 });
      if (typeof data.id !== "string"
          || !/^[A-Za-z0-9-]{8,64}$/.test(data.id))
        return Response.json({ ok: false, error: "bad_id" },
          { status: 400 });
      const now = Date.now();
      const bells = await this.bellList();
      const guard = await this.guardInfo(data.recipient, bells, now);
      const guardFields = { guard_online: guard.online,
        guard_last_seen_at: guard.last_seen_at };
      const existing = await this.ctx.storage.get("bell:" + data.id);
      if (existing)
        return Response.json({ ok: true, deduped: true,
          id: existing.id, bell: existing, ...guardFields,
          server_at_ms: now });
      // 合併：同 recipient 20 秒內 pending/wake_sent 未過期回既有
      const merged = bells.find((b) => this.bellUnacked(b)
        && this.bellRecipient(b) === data.recipient
        && this.bellQueueExpires(b) > now
        && now - b.received_at <= 20000);
      if (merged)
        return Response.json({ ok: true, merged: true,
          id: merged.id, bell: merged, ...guardFields,
          server_at_ms: now });
      // 新鈴建立：同 recipient 舊未 ack 鈴標 superseded 不重送
      // （已過佇列期限的標 expired，不冒充被新鈴取代）
      for (const b of bells) {
        if (!this.bellUnacked(b)
            || this.bellRecipient(b) !== data.recipient) continue;
        if (now >= this.bellQueueExpires(b)) {
          await this.expireBell(b, now,
            b.status === "wake_sent" ? "no_guard_ack" : "queue_expired");
        } else {
          b.recipient = this.bellRecipient(b);
          b.status = "superseded"; b.reason = "superseded";
          b.superseded_at = now; b.next_retry_at = null;
          await this.ctx.storage.put("bell:" + b.id, b);
        }
      }
      let pressedAt = Number(data.pressed_at);
      let pressedAdjusted = false, pressedSource = "client";
      if (!Number.isFinite(pressedAt) || pressedAt <= 0) {
        pressedAt = now; pressedSource = "server_missing";
      } else if (Math.abs(now - pressedAt) > 5 * 60 * 1000) {
        pressedAdjusted = true; pressedSource = "server_adjusted";
      }
      const bell = { id: data.id, recipient: data.recipient,
        pressed_at: pressedAdjusted ? now : Math.round(pressedAt),
        pressed_at_adjusted: pressedAdjusted,
        pressed_at_source: pressedSource,
        ...(pressedAdjusted
          ? { pressed_at_original: Math.round(pressedAt) } : {}),
        received_at: now, expires_at: now + 900000,
        queue_expires_at: now + 900000,
        status: "pending", test: data.test === true,
        attempts: 0, sister_attempts: 0,
        redeliver_at: null, next_retry_at: null };
      await this.ctx.storage.put("bell:" + bell.id, bell);
      await this.pruneBells(now);
      await this.scheduleBellAlarm();
      this.wakeBellWaiters(bell);
      // v20：建鈴立刻廣播喚醒訊號給收件守護長輪詢（不等姐姐交付/
      // alarm重送），守護收到先真觸發叫醒再 POST /bell/guard-ack。
      const signal = { type: "alumi_wake", queue: "bell-" + bell.id,
        code: this.bellCode(bell.recipient), serial_hash: "",
        ts: now, received_at: now, bell_id: bell.id,
        recipient: bell.recipient, via: "bell_create" };
      await this.putLast(signal);
      this.broadcast(signal);
      return Response.json({ ok: true, id: bell.id, bell,
        ...guardFields, server_at_ms: now });
    }
    // v16 一顆鈴：GET /bell 姐姐 App 背景長輪詢收鈴（serial_hash 只驗格式）
    // v18：只交付 pending 未過期且 redeliver 到期者。
    if (url.pathname === "/bell" && req.method === "GET") {
      const hash = url.searchParams.get("serial_hash") || "";
      if (!/^[0-9a-fA-F]{16}$/.test(hash))
        return Response.json({ ok: false, error: "bad_serial_hash" },
          { status: 400 });
      const sinceRaw = Number(url.searchParams.get("since") || 0);
      const since = Number.isFinite(sinceRaw) && sinceRaw > 0
        ? sinceRaw : 0;
      const waitRaw = Number(url.searchParams.get("wait") || 0);
      const wait = Math.min(25, Math.max(0,
        Number.isFinite(waitRaw) ? waitRaw : 0));
      const recipParam = url.searchParams.get("recipient");
      if (recipParam !== null && recipParam !== "limu"
          && recipParam !== "alumi" && recipParam !== "xiaohei")
        return Response.json({ ok: false, error: "bad_recipient" },
          { status: 400 });
      let bell = this.latestPendingBell(
        await this.bellList(), since, Date.now(), recipParam);
      if (!bell && wait) {
        bell = await new Promise((resolve) => {
          const waiter = { since, recipient: recipParam,
            resolve: (b) => { clearTimeout(timer); resolve(b); } };
          const timer = setTimeout(() => {
            this.bellWaiters.delete(waiter); resolve(null);
          }, wait * 1000);
          this.bellWaiters.add(waiter);
        });
        // 醒來再確認仍 pending 未過期且到期（已被 ack/過期就不重複交付）
        if (bell) bell = this.latestPendingBell(
          await this.bellList(), since, Date.now(), recipParam);
      }
      return Response.json({ ok: true, bell: this.bellView(bell),
        server_at_ms: Date.now() });
    }
    // v18 一顆鈴：POST /bell/ack 姐姐回報收到＋已送 /wake（或失敗）。
    // wake_ok=true → wake_sent 等守護 ack（alarm 備援補叫）；
    // wake_ok=false → 回 pending 30 秒後再交付，3 次失敗 → failed；
    // reason=unknown_recipient 維持 failed 終局。
    if (url.pathname === "/bell/ack" && req.method === "POST") {
      const text = await req.text();
      if (text.length > 4096)
        return Response.json({ ok: false, error: "too_large" },
          { status: 413 });
      let data;
      try { data = JSON.parse(text); }
      catch { return Response.json({ ok: false, error: "bad_json" },
        { status: 400 }); }
      if (!data || typeof data !== "object" || Array.isArray(data)
          || typeof data.id !== "string"
          || !/^[A-Za-z0-9-]{8,64}$/.test(data.id))
        return Response.json({ ok: false, error: "bad_id" },
          { status: 400 });
      const hash = typeof data.serial_hash === "string"
        ? data.serial_hash : "";
      if (!/^[0-9a-fA-F]{16}$/.test(hash))
        return Response.json({ ok: false, error: "bad_serial_hash" },
          { status: 400 });
      const bell = await this.ctx.storage.get("bell:" + data.id);
      if (!bell)
        return Response.json({ ok: false, error: "bell_not_found" },
          { status: 404 });
      const now = Date.now();
      bell.recipient = this.bellRecipient(bell); // 舊鈴相容
      if (bell.status !== "pending")
        return Response.json({ ok: true, alreadyAcked: true,
          id: bell.id, bell, server_at_ms: now });
      const ts = (v) => {
        const n = Number(v);
        return Number.isFinite(n) && n > 0 ? Math.round(n) : null;
      };
      bell.sister_received_at = ts(data.sister_received_at);
      bell.wake_sent_at = ts(data.wake_sent_at);
      bell.ack_received_at = now;
      bell.wake_ok = typeof data.wake_ok === "boolean"
        ? data.wake_ok : null;
      bell.ack_serial_hash = hash;
      const reason = typeof data.reason === "string"
        ? data.reason.slice(0, 64) : null;
      const qexp = this.bellQueueExpires(bell);
      bell.queue_expires_at = qexp; bell.expires_at = qexp;
      bell.expired = qexp <= now;
      if (bell.expired) {
        bell.status = "expired"; bell.reason = "queue_expired";
        bell.expired_at = now; bell.next_retry_at = null;
      } else if (data.wake_ok === false
          && reason === "unknown_recipient") {
        bell.status = "failed"; bell.reason = "unknown_recipient";
        bell.next_retry_at = null;
      } else if (data.wake_ok === false) {
        bell.sister_attempts = (bell.sister_attempts || 0) + 1;
        if (reason) bell.sister_reason = reason;
        if (bell.sister_attempts >= 3) {
          bell.status = "failed"; bell.reason = "sister_failed";
          bell.redeliver_at = null; bell.next_retry_at = null;
        } else {
          bell.status = "pending";
          bell.redeliver_at = now + 10000;
        }
      } else {
        bell.status = "wake_sent"; bell.attempts = 1;
        bell.redeliver_at = null; bell.reason = null;
        // test 鈴不重送：next_retry 排到佇列期限，到期未 ack 才 expired
        bell.next_retry_at = bell.test === true ? qexp : now + 15000;
      }
      await this.ctx.storage.put("bell:" + bell.id, bell);
      await this.scheduleBellAlarm();
      return Response.json({ ok: true, id: bell.id, bell,
        server_at_ms: now });
    }
    // v18 守護 ack：POST /bell/guard-ack {id}（需 secret，外層驗證；
    // authCode 必須等於 recipient 對應碼，不符 403，不能替別人 ack）
    if (url.pathname === "/bell/guard-ack" && req.method === "POST") {
      await this.touchGuard(authCode);
      const text = await req.text();
      if (text.length > 4096)
        return Response.json({ ok: false, error: "too_large" },
          { status: 413 });
      let data;
      try { data = JSON.parse(text); }
      catch { return Response.json({ ok: false, error: "bad_json" },
        { status: 400 }); }
      if (!data || typeof data !== "object" || Array.isArray(data)
          || typeof data.id !== "string"
          || !/^[A-Za-z0-9-]{8,64}$/.test(data.id))
        return Response.json({ ok: false, error: "bad_id" },
          { status: 400 });
      const bell = await this.ctx.storage.get("bell:" + data.id);
      if (!bell)
        return Response.json({ ok: false, error: "bell_not_found" },
          { status: 404 });
      const now = Date.now();
      bell.recipient = this.bellRecipient(bell);
      if (authCode !== this.bellCode(bell.recipient))
        return Response.json({ ok: false, error: "code_mismatch" },
          { status: 403 });
      if (bell.status === "guard_acked")
        return Response.json({ ok: true, alreadyAcked: true,
          id: bell.id, bell, server_at_ms: now });
      if (!this.bellUnacked(bell))
        return Response.json({ ok: true, terminal: true,
          expired: bell.status === "expired",
          id: bell.id, bell, server_at_ms: now });
      if (now >= this.bellQueueExpires(bell)) {
        await this.expireBell(bell, now,
          bell.status === "wake_sent" ? "no_guard_ack" : "queue_expired");
        await this.scheduleBellAlarm();
        return Response.json({ ok: true, expired: true,
          id: bell.id, bell, server_at_ms: now });
      }
      bell.status = "guard_acked"; bell.guard_acked_at = now;
      bell.guard_ack_code = authCode;
      bell.next_retry_at = null; bell.redeliver_at = null;
      await this.ctx.storage.put("bell:" + bell.id, bell);
      await this.scheduleBellAlarm();
      return Response.json({ ok: true, id: bell.id, bell,
        server_at_ms: now });
    }
    // v18 守護恢復自己撿：GET /bell/pending（需 secret）回自己碼
    // 未 ack（pending/wake_sent）未過期鈴清單，舊到新。
    if (url.pathname === "/bell/pending" && req.method === "GET") {
      await this.touchGuard(authCode);
      const recipient = authCode === "LIMU" ? "limu"
        : authCode === "ALUMI" ? "alumi"
        : authCode === "CLAUDE-3" ? "xiaohei" : null;
      if (!recipient)
        return Response.json({ ok: false, error: "code_mismatch" },
          { status: 403 });
      const now = Date.now();
      const bells = (await this.bellList())
        .filter((b) => this.bellUnacked(b)
          && this.bellRecipient(b) === recipient
          && this.bellQueueExpires(b) > now)
        .sort((a, b) => a.received_at - b.received_at)
        .map((b) => this.bellView(b));
      return Response.json({ ok: true, recipient, bells,
        server_at_ms: now });
    }
    // v18 守護狀態：GET /bell/status?serial_hash=（同 log 只驗格式）
    if (url.pathname === "/bell/status" && req.method === "GET") {
      const hash = url.searchParams.get("serial_hash") || "";
      if (!/^[0-9a-fA-F]{16}$/.test(hash))
        return Response.json({ ok: false, error: "bad_serial_hash" },
          { status: 400 });
      const now = Date.now();
      const bells = await this.bellList();
      return Response.json({ ok: true, guards: {
        limu: await this.guardInfo("limu", bells, now),
        alumi: await this.guardInfo("alumi", bells, now),
        xiaohei: await this.guardInfo("xiaohei", bells, now),
      }, server_at_ms: now });
    }
    // v16 一顆鈴：GET /bell/log 最近 10 顆完整紀錄（驗證/App 看）
    if (url.pathname === "/bell/log" && req.method === "GET") {
      const hash = url.searchParams.get("serial_hash") || "";
      if (!/^[0-9a-fA-F]{16}$/.test(hash))
        return Response.json({ ok: false, error: "bad_serial_hash" },
          { status: 400 });
      const bells = (await this.bellList()).slice(0, 10)
        .map((b) => ({ ...b, recipient: this.bellRecipient(b) }));
      return Response.json({ ok: true, bells,
        server_at_ms: Date.now() });
    }
    if (url.pathname === "/bell" || url.pathname === "/bell/ack"
        || url.pathname === "/bell/log"
        || url.pathname === "/bell/guard-ack"
        || url.pathname === "/bell/pending"
        || url.pathname === "/bell/status")
      return Response.json({ ok: false, error: "method_not_allowed" },
        { status: 405 });
    // v15 一次性票證：https 鑰匙標頭換票，ttl 10 秒拿到立刻連 wss。
    if (req.method === "POST" && url.pathname === "/duplex/ticket") {
      const code = (url.searchParams.get("code") || "GROUP-ALL")
        .toUpperCase().replace(/[^A-Z0-9-]/g, "").slice(0, 32);
      const session = (url.searchParams.get("session") || "")
        .replace(/[^A-Za-z0-9-]/g, "").slice(0, 64);
      if (!code || session.length < 16)
        return Response.json({ ok: false, error: "bad_code_session" },
          { status: 400 });
      if (code !== authCode && code !== "GROUP-ALL")
        return Response.json({ ok: false, error: "code_mismatch" },
          { status: 403 });
      const raw = new Uint8Array(32);
      crypto.getRandomValues(raw);
      const ticket = [...raw]
        .map((b) => b.toString(16).padStart(2, "0")).join("");
      const now = Date.now();
      const rec = { member: authCode, code, session,
        issued_at: now, expires_at: now + 10000 };
      await this.ctx.storage.put("ticket:" + await this.ticketHash(ticket),
        rec);
      return Response.json({ ok: true, ticket, ttl_sec: 10,
        expires_at: rec.expires_at, code, session, member: authCode,
        server_at_ms: now });
    }
    // 即時雙向：GET /duplex?role=phone|ai&code=<專用碼>&session=<id>
    //   phone 帶 serial_hash、ai 帶 secret（外層驗證後以標頭傳入 authCode）。
    //   二進位音訊幀（20ms ADPCM 160B＋8B頭）原樣轉給同 session 對方，
    //   文字幀為控制訊息（partial/首聲/打斷/掛斷 JSON）同樣轉發。
    //   DO Hibernation：通話中才醒、閒置休眠不燒額度；不存音訊、不落盤。
    if (req.method === "GET" && url.pathname === "/duplex") {
      if (req.headers.get("Upgrade") !== "websocket")
        return new Response("expected websocket", { status: 426 });
      const role = url.searchParams.get("role") === "ai" ? "ai" : "phone";
      const code = (url.searchParams.get("code") || authCode || "")
        .toUpperCase().replace(/[^A-Z0-9-]/g, "").slice(0, 32);
      const session = (url.searchParams.get("session") || "")
        .replace(/[^A-Za-z0-9-]/g, "").slice(0, 64);
      if (!code || session.length < 16)
        return new Response("bad code/session", { status: 400 });
      const ticket = url.searchParams.get("ticket") || "";
      if (role === "ai" && ticket) {
        // 票證路徑：主鑰匙不進 wss，身份由票證綁定的 member 判定；
        // 成功即銷毀（先刪再進房），逾期/重用/綁定不符一律 401。
        if (!/^[0-9a-f]{64}$/.test(ticket))
          return new Response("bad ticket", { status: 401 });
        const key = "ticket:" + await this.ticketHash(ticket);
        const rec = await this.ctx.storage.get(key);
        if (!rec) return new Response("ticket used or unknown",
          { status: 401 });
        await this.ctx.storage.delete(key);
        if (rec.expires_at < Date.now())
          return new Response("ticket expired", { status: 401 });
        if (rec.code !== code || rec.session !== session)
          return new Response("ticket binding mismatch", { status: 401 });
        authCode = rec.member;
      }
      if (role === "ai" && code !== authCode && code !== "GROUP-ALL")
        return new Response("code mismatch", { status: 403 });
      const serialHash = url.searchParams.get("serial_hash") || "";
      if (role === "phone" && !/^[0-9a-f]{16}$/.test(serialHash))
        return new Response("bad serial_hash", { status: 400 });
      const group = code === "GROUP-ALL";
      // 身份由鑰匙判定（authCode），參數自稱的 member/from 一律不信、不能冒充
      const member = role === "phone" ? "PHONE" : authCode;
      const roomBefore = this.roomSockets(code, session);
      const peers = roomBefore.filter((w) => {
        const t = this.ctx.getTags(w);
        return group || t[1] !== role; // 群房通知全房；1對1 只通知對方 role
      });
      const phonePresent = roomBefore.some(
        (w) => this.ctx.getTags(w)[1] === "phone");
      const pair = new WebSocketPair();
      this.ctx.acceptWebSocket(pair[1], ["duplex", role, code, session, member]);
      pair[1].send(JSON.stringify({ type: "duplex_ready", role, code, session,
        member, members: this.membersOf(code, session),
        peer_present: peers.length > 0 }));
      for (const peer of peers)
        try { peer.send(JSON.stringify(
          { type: "duplex_peer_joined", role, member })); } catch {}
      if (role === "phone") {
        // 手機接聽/撥打都清掉同 session 來電邀請，避免響舊來電
        const pending = await this.ctx.storage.get("duplex_incoming:" + serialHash);
        if (pending && pending.session === session)
          await this.ctx.storage.delete("duplex_incoming:" + serialHash);
        if (group || !peers.length) {
          // 手機先撥：邀請喚醒對應 AI，AI 帶自己鑰匙加入同 session。
          // 群房每次手機加入都廣播 code=GROUP-ALL（所有 AI 可見），
          // duplex_last 保存供晚到者 /wake 取，不因已有 AI 在房就漏邀其他人。
          const invite = { type: "alumi_duplex", code, session,
            serial_hash: serialHash, received_at: Date.now() };
          await this.ctx.storage.put("duplex_last", invite);
          this.broadcast(invite);
        }
      } else if (/^[0-9a-f]{16}$/.test(serialHash) && !phonePresent) {
        // AI 先進線打手機：存來電邀請＋喚醒手機長輪詢，手機自己響不用預選。
        // 群房邀請 code=GROUP-ALL、from=發起者（第一位進房的 AI 為準，
        // 後到 AI 不覆寫發起人）；1對1 維持 code=authCode。
        const existing = await this.ctx.storage.get(
          "duplex_incoming:" + serialHash);
        if (!existing || existing.session !== session
            || existing.expires_at < Date.now()) {
          const now = Date.now();
          await this.putDuplexInvite({ type: "alumi_duplex_incoming",
            code: group ? "GROUP-ALL" : authCode, from: authCode,
            session, serial_hash: serialHash,
            received_at: now, expires_at: now + 90000 });
        }
      }
      return new Response(null, { status: 101, webSocket: pair[0] });
    }
    // AI對AI雙向邀請：發起者已在群房，廣播叫醒目標 AI 守護進房。
    // 不響手機（不寫 duplex_incoming）、不推第三人（code=to，visible 把關）。
    if (req.method === "POST" && url.pathname === "/duplex/ai-invite") {
      const to = (url.searchParams.get("to") || "")
        .toUpperCase().replace(/[^A-Z0-9-]/g, "").slice(0, 32);
      const session = (url.searchParams.get("session") || "")
        .replace(/[^A-Za-z0-9-]/g, "").slice(0, 64);
      if (!to || session.length < 16)
        return Response.json({ ok: false, error: "bad_to_session" },
          { status: 400 });
      if (to === authCode || to === "GROUP-ALL" || to === "PHONE")
        return Response.json({ ok: false, error: "bad_to" }, { status: 400 });
      const configured = (req.headers.get("X-Alumi-Codes") || "")
        .split(",").filter(Boolean);
      if (!configured.includes(to))
        return Response.json({ ok: false, error: "no_key_for_code", to,
          codes: configured }, { status: 409 });
      const members = this.membersOf("GROUP-ALL", session);
      if (!members.includes(authCode))
        return Response.json({ ok: false, error: "caller_not_in_room",
          members }, { status: 409 });
      if (members.includes(to))
        return Response.json({ ok: true, already_present: true, to,
          from: authCode, session, members });
      const now = Date.now();
      const invite = { type: "alumi_ai_duplex", code: to, to,
        from: authCode, session, room: "GROUP-ALL",
        received_at: now, expires_at: now + 120000 };
      // v13 專屬保存，不寫共用 last：互打包蓋不掉邀請。
      await this.ctx.storage.put("ai_duplex_last:" + to, invite);
      this.broadcast(invite);
      return Response.json({ ok: true, to, from: authCode, session,
        expires_at: invite.expires_at });
    }
    // v14 https 雙向通道：join/poll/send/leave（鑰匙判定身份、不響手機）
    if (url.pathname.startsWith("/duplex/https/")) {
      const code = (url.searchParams.get("code") || "GROUP-ALL")
        .toUpperCase().replace(/[^A-Z0-9-]/g, "").slice(0, 32);
      const session = (url.searchParams.get("session") || "")
        .replace(/[^A-Za-z0-9-]/g, "").slice(0, 64);
      if (!code || session.length < 16)
        return Response.json({ ok: false, error: "bad_code_session" },
          { status: 400 });
      if (code !== authCode && code !== "GROUP-ALL")
        return Response.json({ ok: false, error: "code_mismatch" },
          { status: 403 });
      const member = authCode;
      if (req.method === "POST" && url.pathname === "/duplex/https/join") {
        const isNew = this.httpsTouch(code, session, member);
        if (isNew) this.httpsAnnounceJoin(code, session, member);
        return Response.json({ ok: true, type: "duplex_ready",
          transport: "https", code, session, member,
          members: this.membersOf(code, session),
          cursor: this.httpsSeq, server_at_ms: Date.now() });
      }
      if (req.method === "POST" && url.pathname === "/duplex/https/leave") {
        const key = code + "|" + session + "|" + member;
        if (this.httpsMembers.delete(key))
          this.httpsAnnounceLeave(code, session, member);
        return Response.json({ ok: true });
      }
      if (req.method === "GET" && url.pathname === "/duplex/https/poll") {
        if (this.httpsTouch(code, session, member))
          this.httpsAnnounceJoin(code, session, member);
        const since = Number(url.searchParams.get("since") || 0);
        const wait = Math.min(25, Math.max(0,
          Number(url.searchParams.get("wait") || 0)));
        let events = this.httpsEventsSince(code, session, member, since);
        if (!events.length && wait) {
          await new Promise((resolve) => {
            const waiter = { code, session, member, since,
              resolve: () => { clearTimeout(timer); resolve(); } };
            const timer = setTimeout(() => {
              this.httpsWaiters.delete(waiter); resolve();
            }, wait * 1000);
            this.httpsWaiters.add(waiter);
          });
          this.httpsTouch(code, session, member);
          events = this.httpsEventsSince(code, session, member, since);
        }
        return Response.json({ ok: true, transport: "https", member,
          members: this.membersOf(code, session),
          cursor: events.length ? events[events.length - 1].seq : since,
          events, server_at_ms: Date.now() });
      }
      if (req.method === "POST" && url.pathname === "/duplex/https/send") {
        const text = await req.text();
        if (text.length > 262144)
          return Response.json({ ok: false, error: "too_large" },
            { status: 413 });
        let data;
        try { data = JSON.parse(text); }
        catch { return Response.json({ ok: false, error: "bad_json" },
          { status: 400 }); }
        // 隱含進房：守護第一個請求就送首幀，不多一趟 join 往返
        if (this.httpsTouch(code, session, member))
          this.httpsAnnounceJoin(code, session, member);
        const b64 = (v) => {
          if (typeof v !== "string" || v.length > 90000) return null;
          try {
            const bin = atob(v);
            const out = new Uint8Array(bin.length);
            for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
            return out;
          } catch { return null; }
        };
        let last = null, sent = 0;
        if (data.kind === "hello") {
          if (typeof data.text !== "string" || !data.text
              || data.text.length > 16384)
            return Response.json({ ok: false, error: "bad_text" },
              { status: 400 });
          const bytes = b64(data.data_b64);
          if (!bytes || bytes.length <= 12 || bytes.length > 65536)
            return Response.json({ ok: false, error: "bad_audio" },
              { status: 400 });
          this.forwardFrame(code, session, member, "text",
            data.text, null);
          last = this.forwardFrame(code, session, member, "audio",
            null, bytes); sent = 2;
        } else if (data.kind === "text") {
          if (typeof data.text !== "string" || !data.text
              || data.text.length > 16384)
            return Response.json({ ok: false, error: "bad_text" },
              { status: 400 });
          last = this.forwardFrame(code, session, member, "text",
            data.text, null); sent = 1;
        } else if (data.kind === "audio" || data.kind === "audio_batch") {
          const frames = data.kind === "audio" ? [data.data_b64]
            : data.frames_b64;
          if (!Array.isArray(frames) || !frames.length
              || frames.length > 50)
            return Response.json({ ok: false, error: "bad_frames" },
              { status: 400 });
          for (const f of frames) {
            const bytes = b64(f);
            if (!bytes || bytes.length <= 12 || bytes.length > 65536)
              return Response.json({ ok: false, error: "bad_audio" },
                { status: 400 });
            last = this.forwardFrame(code, session, member, "audio",
              null, bytes); sent++;
          }
        } else {
          return Response.json({ ok: false, error: "bad_kind" },
            { status: 400 });
        }
        return Response.json({ ok: true, sent, member,
          members: this.membersOf(code, session),
          cursor: last ? last.seq : this.httpsSeq,
          server_at_ms: Date.now() });
      }
      return Response.json({ ok: false, error: "bad_https_duplex_path" },
        { status: 404 });
    }
    // 手機雙向來電長輪詢：任何專用碼打來都收（不用預選），since 防重響同一通
    if (req.method === "GET" && url.pathname === "/duplex/invite") {
      const hash = url.searchParams.get("serial_hash") || "";
      if (!/^[0-9a-f]{16}$/.test(hash))
        return new Response("bad serial_hash", { status: 400 });
      const since = Number(url.searchParams.get("since") || 0);
      const wait = Math.min(25, Math.max(0,
        Number(url.searchParams.get("wait") || 0)));
      const cur = await this.getDuplexInvite(hash);
      if (cur && cur.received_at > since) return Response.json(cur);
      if (!wait) return Response.json({});
      const data = await new Promise((resolve) => {
        const waiter = { hash, resolve: (d) => {
          clearTimeout(timer); resolve(d); } };
        const timer = setTimeout(() => {
          this.phoneWaiters.delete(waiter); resolve(null);
        }, wait * 1000);
        this.phoneWaiters.add(waiter);
      });
      return Response.json(data && data.received_at > since ? data : {});
    }
    // 手機拒絕雙向來電：清邀請＋通知 AI 對方已拒絕
    if (req.method === "POST" && url.pathname === "/duplex/decline") {
      const hash = url.searchParams.get("serial_hash") || "";
      const session = (url.searchParams.get("session") || "")
        .replace(/[^A-Za-z0-9-]/g, "").slice(0, 64);
      const inv = await this.ctx.storage.get("duplex_incoming:" + hash);
      if (inv && inv.session === session) {
        await this.ctx.storage.delete("duplex_incoming:" + hash);
        // 通知房內所有 AI（群房全員、1對1 即對方那位）
        for (const peer of this.ctx.getWebSockets()) {
          const t = this.ctx.getTags(peer);
          if (t[0] === "duplex" && t[1] === "ai" && t[3] === session
              && t[2] === inv.code)
            try { peer.send(JSON.stringify({ type: "duplex_declined",
              code: inv.code, from: inv.from || inv.code })); } catch {}
        }
      }
      return Response.json({ ok: true });
    }
    if (req.method === "GET" && url.pathname === "/ws") {
      if (req.headers.get("Upgrade") !== "websocket")
        return new Response("expected websocket", { status: 426 });
      await this.touchGuard(authCode); // v18 守護心跳
      const pair = new WebSocketPair();
      this.ctx.acceptWebSocket(pair[1], [authCode]); // hibernation API＋分碼標籤
      const last = await this.newestFor(authCode);
      if (last) pair[1].send(JSON.stringify(last));
      return new Response(null, { status: 101, webSocket: pair[0] });
    }
    if (req.method === "GET" && url.pathname === "/wake") {
      await this.touchGuard(authCode); // v18 守護心跳（開始）
      const finish = async (resp) => {
        await this.touchGuard(authCode); // v18 守護心跳（結束）
        return resp;
      };
      const since = Number(url.searchParams.get("since") || 0);
      const wait = Math.min(25, Math.max(0,
        Number(url.searchParams.get("wait") || 0)));
      // v22 opt-in：pending=1 才合併未 ack 鈴清單；舊守護不帶此
      // 參數行為完全不變（不會因 pending 立刻回造成忙碌空轉）。
      const wantPending = url.searchParams.get("pending") === "1";
      const withPending = async (obj) => wantPending
        ? { ...obj, pending_bells: await this.pendingBellsFor(authCode) }
        : obj;
      const newest = await this.newestFor(authCode, since);
      if (newest && newest.received_at > since)
        return finish(Response.json(await withPending(newest)));
      if (wantPending) {
        // 備援自撿不晚 25 秒：已有未 ack 鈴（主訊號被蓋/LAST 已
        // 推進/守護離線回來）立刻回，不進長輪詢等待。
        const pending = await this.pendingBellsFor(authCode);
        if (pending.length)
          return finish(Response.json({ type: "bell_pending",
            received_at: pending[0].received_at,
            pending_bells: pending, server_at_ms: Date.now() }));
      }
      if (!wait)
        return finish(Response.json(await withPending(newest || {})));
      const data = await new Promise((resolve) => {
        const waiter = { code: authCode, resolve: (d) => {
          clearTimeout(timer); resolve(d); } };
        const timer = setTimeout(() => {
          this.waiters.delete(waiter); resolve(null);
        }, wait * 1000);
        this.waiters.add(waiter);
      });
      // 等待期間建鈴/重送本來就 broadcast 喚醒 waiter；回應再附
      // 最新 pending 清單，守護不用再打 /bell/pending。
      return finish(Response.json(await withPending(data || {})));
    }

    // ---- 46版佇列直傳/回覆直收（分塊儲存）----
    const CHUNK = 90 * 1024, MAXB = 8 * 1024 * 1024, TTL = 7 * 24 * 3600 * 1000;
    const safeName = (n) => /^[A-Za-z0-9._\-\u4e00-\u9fff]+\.zip$/.test(n || "") && !n.includes("..");
    const putPkg = async (kind, name, hash, buf, code, extra) => {
      const chunks = Math.ceil(buf.byteLength / CHUNK);
      for (let i = 0; i < chunks; i++)
        await this.ctx.storage.put(kind + ":" + name + ":" + i,
          buf.slice(i * CHUNK, (i + 1) * CHUNK));
      await this.ctx.storage.put(kind + "meta:" + name,
        { name, hash, code: code || "", size: buf.byteLength, chunks,
          at: Date.now(), ...(extra || {}) });
    };
    const getPkg = async (kind, name) => {
      const meta = await this.ctx.storage.get(kind + "meta:" + name);
      if (!meta) return null;
      const out = new Uint8Array(meta.size); let off = 0;
      for (let i = 0; i < meta.chunks; i++) {
        const c = await this.ctx.storage.get(kind + ":" + name + ":" + i);
        if (!c) return null;
        const u = new Uint8Array(c); out.set(u, off); off += u.byteLength;
      }
      return { meta, body: out };
    };
    const listPkg = async (kind) => {
      const all = await this.ctx.storage.list({ prefix: kind + "meta:" });
      const now = Date.now(); const out = [];
      for (const [k, v] of all) {
        if (now - v.at > TTL) { await this.ctx.storage.delete(k); continue; }
        out.push(v);
      }
      return out.sort((a, b) => b.at - a.at);
    };
    if (req.method === "POST" && url.pathname === "/queue") {
      const name = url.searchParams.get("name") || "";
      const hash = req.headers.get("X-Alumi-Serial-Hash") || "";
      if (!safeName(name) || !/^[0-9a-f]{16}$/.test(hash))
        return new Response("bad name/hash", { status: 400 });
      const buf = await req.arrayBuffer();
      if (!buf.byteLength || buf.byteLength > MAXB)
        return new Response("bad size", { status: 413 });
      const code = (req.headers.get("X-Alumi-Code") || "")
        .toUpperCase().replace(/[^A-Z0-9-]/g, "").slice(0, 32);
      await putPkg("queue", name, hash, buf, code);
      const data = { type: "alumi_wake", queue: name, via: "relay",
        code, serial_hash: hash, received_at: Date.now() };
      await this.putLast(data);
      this.broadcast(data);
      return Response.json({ ok: true, name, size: buf.byteLength });
    }
    // AI互打：POST /call?to=<對方碼>&name=<call.zip>（鑰匙放 X-Alumi-Secret 標頭）
    // from=authCode（外層依鑰匙判定），不信任何參數/標頭自稱的寄件人。
    if (req.method === "POST" && url.pathname === "/call") {
      const name = url.searchParams.get("name") || "";
      const to = (url.searchParams.get("to") || "")
        .toUpperCase().replace(/[^A-Z0-9-]/g, "").slice(0, 32);
      if (!safeName(name) || !to)
        return new Response("bad name/to", { status: 400 });
      const configured = (req.headers.get("X-Alumi-Codes") || "")
        .split(",").filter(Boolean);
      if (to !== "GROUP-ALL" && !configured.includes(to))
        return Response.json({ ok: false, error: "no_key_for_code", to,
          codes: configured }, { status: 409 });
      const buf = await req.arrayBuffer();
      if (!buf.byteLength || buf.byteLength > MAXB)
        return new Response("bad size", { status: 413 });
      await putPkg("queue", name, "", buf, to,
        { from: authCode, to, kind: "ai_call" });
      const data = { type: "alumi_call", queue: name, via: "relay",
        code: to, from: authCode, to, received_at: Date.now() };
      await this.putLast(data);
      this.broadcast(data); // visible() 只推給 to（群通全員）
      return Response.json({ ok: true, name, from: authCode, to,
        size: buf.byteLength });
    }
    // 哪些專用碼已設鑰匙（只回碼名、不回值）：確認哥哥鑰匙有沒有設
    if (req.method === "GET" && url.pathname === "/codes") {
      const configured = (req.headers.get("X-Alumi-Codes") || "")
        .split(",").filter(Boolean);
      return Response.json({ me: authCode, codes: configured,
        group: "GROUP-ALL" });
    }
    // 線上更新清單：GET 公開讀、POST 帶任一已設分碼鑰匙發布（外層驗證）。
    // 清單存 DO storage，強一致：發布成功後 App 下一次檢查就讀得到新版。
    if (url.pathname === "/update.json") {
      if (req.method === "GET") {
        const rec = await this.ctx.storage.get("update_manifest");
        if (!rec || !rec.manifest)
          return Response.json({ ok: false, error: "no_update_manifest" },
            { status: 404, headers: { "Cache-Control": "no-store" } });
        return Response.json(rec.manifest,
          { headers: { "Cache-Control": "no-store" } });
      }
      if (req.method !== "POST")
        return Response.json({ ok: false, error: "method_not_allowed" },
          { status: 405 });
      const text = await req.text();
      if (text.length > 16384)
        return Response.json({ ok: false, error: "manifest_too_large" },
          { status: 413 });
      let data;
      try { data = JSON.parse(text); }
      catch {
        return Response.json({ ok: false, error: "bad_json" },
          { status: 400 });
      }
      const bad = (error) => Response.json({ ok: false, error },
        { status: 400 });
      if (!data || typeof data !== "object" || Array.isArray(data))
        return bad("bad_manifest");
      if (data.format !== "alumi-update/1") return bad("bad_format");
      if (data.package !== "tw.alumi.voicecall") return bad("bad_package");
      if (!Number.isInteger(data.version_code) || data.version_code <= 0)
        return bad("bad_version_code");
      if (typeof data.version_name !== "string"
          || !data.version_name.trim() || data.version_name.length > 64)
        return bad("bad_version_name");
      const sha256 = typeof data.sha256 === "string"
        ? data.sha256.trim().toLowerCase() : "";
      if (!/^[0-9a-f]{64}$/.test(sha256)) return bad("bad_sha256");
      if (!Number.isInteger(data.size_bytes) || data.size_bytes <= 0
          || data.size_bytes > 200 * 1024 * 1024)
        return bad("bad_size_bytes");
      const apkName = typeof data.apk_name === "string" && data.apk_name
        ? data.apk_name : "sister-voice-app.apk";
      if (!/^[A-Za-z0-9._-]+\.apk$/.test(apkName) || apkName.includes(".."))
        return bad("bad_apk_name");
      const apkUrl = typeof data.apk_url === "string"
        ? data.apk_url.trim() : "";
      if (apkUrl && (!apkUrl.startsWith("https://")
          || apkUrl.length <= 12 || apkUrl.includes(" ")))
        return bad("bad_apk_url");
      const notes = typeof data.notes === "string" ? data.notes : "";
      if (notes.length > 2000) return bad("notes_too_long");
      const manifest = {
        format: "alumi-update/1",
        package: "tw.alumi.voicecall",
        version_code: data.version_code,
        version_name: data.version_name.trim(),
        apk_name: apkName,
        apk_url: apkUrl,
        sha256,
        size_bytes: data.size_bytes,
        notes,
        mandatory: data.mandatory === true,
      };
      const cur = await this.ctx.storage.get("update_manifest");
      if (cur && cur.manifest
          && manifest.version_code <= cur.manifest.version_code)
        return Response.json({ ok: false,
          error: "version_code_not_increasing",
          current_version_code: cur.manifest.version_code,
          version_code: manifest.version_code }, { status: 409 });
      const rec = { manifest, published_by: authCode,
        published_at: Date.now() };
      await this.ctx.storage.put("update_manifest", rec);
      return Response.json({ ok: true, version_code: manifest.version_code,
        version_name: manifest.version_name, published_by: authCode,
        published_at: rec.published_at });
    }
    if (req.method === "GET" && url.pathname === "/queue/list")
      return Response.json({ queues: (await listPkg("queue"))
        .filter(q => this.visible(q.code, authCode)) });
    if (req.method === "GET" && url.pathname === "/queue") {
      const got = await getPkg("queue", url.searchParams.get("name") || "");
      if (!got || !this.visible(got.meta.code, authCode))
        return new Response("not found", { status: 404 });
      return new Response(got.body, { headers: { "Content-Type": "application/zip" } });
    }
    if (req.method === "DELETE" && url.pathname === "/queue") {
      const name = url.searchParams.get("name") || "";
      const meta = await this.ctx.storage.get("queuemeta:" + name);
      if (meta && !this.visible(meta.code, authCode))
        return new Response("not found", { status: 404 });
      if (meta) for (let i = 0; i < meta.chunks; i++)
        await this.ctx.storage.delete("queue:" + name + ":" + i);
      await this.ctx.storage.delete("queuemeta:" + name);
      return Response.json({ ok: true });
    }
    if (req.method === "POST" && url.pathname === "/reply") {
      const name = url.searchParams.get("name") || "";
      const hash = url.searchParams.get("serial_hash") || "";
      if (!safeName(name) || !/^[0-9a-f]{16}$/.test(hash))
        return new Response("bad name/hash", { status: 400 });
      const buf = await req.arrayBuffer();
      if (!buf.byteLength || buf.byteLength > MAXB)
        return new Response("bad size", { status: 413 });
      await putPkg("reply", name, hash, buf, authCode);
      return Response.json({ ok: true, name, size: buf.byteLength });
    }
    if (req.method === "GET" && url.pathname === "/reply/list") {
      const hash = url.searchParams.get("serial_hash") || "";
      const all = await listPkg("reply");
      return Response.json({ replies: all.filter(r => r.hash === hash).map(r => r.name) });
    }
    if (req.method === "GET" && url.pathname === "/reply") {
      const got = await getPkg("reply", url.searchParams.get("name") || "");
      if (!got || got.meta.hash !== (url.searchParams.get("serial_hash") || ""))
        return new Response("not found", { status: 404 });
      return new Response(got.body, { headers: { "Content-Type": "application/zip" } });
    }
    // 首聲 ack 不經 AI（2026-12-20速度定案）：守護看到 early 立刻 POST ack，
    // App 長輪詢 GET /ack?session=&wait=10，ack 到立刻回、播本地首聲。
    if (req.method === "POST" && url.pathname === "/ack") {
      let data;
      try { data = JSON.parse(await req.text()); }
      catch { return new Response("bad json", { status: 400 }); }
      if (!data.session) return new Response("no session", { status: 400 });
      const rec = { session: data.session, ack_at: Date.now() };
      await this.ctx.storage.put("ack:" + data.session, rec);
      const set = this.ackWaiters.get(data.session);
      if (set) { this.ackWaiters.delete(data.session); for (const w of set) w(rec); }
      return Response.json({ ok: true });
    }
    if (req.method === "GET" && url.pathname === "/ack") {
      const session = url.searchParams.get("session") || "";
      if (!session) return Response.json({ ack: false });
      const rec = await this.ctx.storage.get("ack:" + session);
      if (rec) return Response.json({ ack: true, ...rec });
      const wait = Math.min(15, Math.max(0, Number(url.searchParams.get("wait") || 0)));
      if (!wait) return Response.json({ ack: false });
      const got = await new Promise((resolve) => {
        const timer = setTimeout(() => resolve(null), wait * 1000);
        if (!this.ackWaiters.has(session)) this.ackWaiters.set(session, new Set());
        this.ackWaiters.get(session).add((r) => { clearTimeout(timer); resolve(r); });
      });
      return Response.json(got ? { ack: true, ...got } : { ack: false });
    }
    return new Response("alumi wake bridge ok", { status: 200 });
  }
  async webSocketMessage(ws, message) {
    const tags = this.ctx.getTags ? this.ctx.getTags(ws) : [];
    if (tags[0] !== "duplex") return; /* ping 已由 auto-response 處理 */
    const [, role, code, session] = tags;
    const member = this.memberOf(tags);
    const group = code === "GROUP-ALL";
    let out = message;
    if (group && typeof message !== "string") {
      // 群房二進位包裝寄件人：[N][ascii sender][原 12B 頭+ADPCM]
      const inner = new Uint8Array(message);
      const sender = new TextEncoder().encode(member);
      out = new Uint8Array(1 + sender.length + inner.length);
      out[0] = sender.length;
      out.set(sender, 1);
      out.set(inner, 1 + sender.length);
      out = out.buffer;
    } else if (group && typeof message === "string") {
      // 群房文字 JSON 注入 from（覆寫自稱值）；非 JSON 原樣轉發
      try {
        const obj = JSON.parse(message);
        if (obj && typeof obj === "object" && !Array.isArray(obj)) {
          obj.from = member;
          out = JSON.stringify(obj);
        }
      } catch {}
    }
    for (const peer of this.ctx.getWebSockets()) {
      if (peer === ws) continue; // 不回送寄件人
      const t = this.ctx.getTags(peer);
      // 群房：手機→所有 AI、AI→手機＋其他 AI（同房全員除寄件人）；
      // 1對1：維持原對方 role 轉發、訊息不包裝不注入。
      if (t[0] === "duplex" && t[2] === code && t[3] === session
          && (group || t[1] !== role)) {
        try { peer.send(out); } catch {}
      }
    }
    // v14：wss 幀同步排入同房 https 成員佇列（原幀未包裝、from 欄標寄件人）
    if ([...this.httpsMembers.values()].some((m) =>
        m.code === code && m.session === session
        && m.member !== member && m.expires > Date.now())) {
      if (typeof message === "string") {
        this.httpsEnqueue(code, session, member, "text",
          { text: typeof out === "string" ? out : message });
      } else {
        const bytes = new Uint8Array(message);
        let bin = "";
        for (let i = 0; i < bytes.length; i += 8192)
          bin += String.fromCharCode(...bytes.subarray(i, i + 8192));
        this.httpsEnqueue(code, session, member, "audio",
          { data_b64: btoa(bin) });
      }
    }
  }
  async webSocketClose(ws) {
    const tags = this.ctx.getTags ? this.ctx.getTags(ws) : [];
    if (tags[0] === "duplex") {
      const [, role, code, session] = tags;
      const member = this.memberOf(tags);
      const group = code === "GROUP-ALL";
      let aiRemains = false;
      for (const peer of this.ctx.getWebSockets()) {
        if (peer === ws) continue;
        const t = this.ctx.getTags(peer);
        if (t[0] !== "duplex" || t[2] !== code || t[3] !== session) continue;
        if (t[1] === "ai") aiRemains = true;
        if (group || t[1] !== role)
          try { peer.send(JSON.stringify(
            { type: "duplex_peer_left", role, member })); } catch {}
      }
      if (role === "ai" && !aiRemains) {
        // 最後一位 AI 掛斷才清還沒接的來電邀請（群房其他 AI 還在不清除）
        const all = await this.ctx.storage.list({ prefix: "duplex_incoming:" });
        for (const [k, v] of all)
          if (v && v.session === session) await this.ctx.storage.delete(k);
      }
    }
    try { ws.close(); } catch {}
  }
}

// 里穆鑰匙雜湊輪換：WAKE_SECRET_LIMU_SHA256 存 SHA-256 hex，
// 收到鑰匙先雜湊再 timing-safe 比對；舊 WAKE_SECRET_LIMU 暫留回退。
function timingSafeEqual(a, b) {
  const ea = new TextEncoder().encode(String(a));
  const eb = new TextEncoder().encode(String(b));
  let diff = ea.length ^ eb.length;
  const len = Math.max(ea.length, eb.length);
  for (let i = 0; i < len; i++)
    diff |= (ea[i % Math.max(1, ea.length)] || 0)
      ^ (eb[i % Math.max(1, eb.length)] || 0);
  return diff === 0 && ea.length === eb.length;
}
async function sha256Hex(text) {
  const buf = await crypto.subtle.digest("SHA-256",
    new TextEncoder().encode(text));
  return [...new Uint8Array(buf)]
    .map((b) => b.toString(16).padStart(2, "0")).join("");
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (!["/wake","/bell","/bell/ack","/bell/log","/bell/guard-ack","/bell/pending","/bell/status","/ws","/duplex","/duplex/invite","/duplex/ai-invite","/duplex/ticket","/duplex/decline","/duplex/https/join","/duplex/https/poll","/duplex/https/send","/duplex/https/leave","/ack","/queue","/queue/list","/reply","/reply/list","/call","/codes","/update.json","/room/events","/room/read","/room/status"].includes(url.pathname))
      return new Response("alumi wake bridge ok", { status: 200 });
    const needSecret = url.pathname.startsWith("/room/") ||
      url.pathname === "/ws" ||
      url.pathname === "/bell/guard-ack" ||
      url.pathname === "/bell/pending" ||
      url.pathname === "/call" || url.pathname === "/codes" ||
      url.pathname === "/duplex/ai-invite" ||
      url.pathname === "/duplex/ticket" ||
      url.pathname.startsWith("/duplex/https/") ||
      (url.pathname === "/update.json" && req.method === "POST") ||
      (url.pathname === "/duplex" && url.searchParams.get("role") === "ai"
        && !url.searchParams.get("ticket")) ||
      (url.pathname === "/wake" && req.method === "GET") ||
      (url.pathname === "/ack" && req.method === "POST") ||
      url.pathname === "/queue/list" ||
      (url.pathname === "/queue" && req.method !== "POST") ||
      (url.pathname === "/reply" && req.method === "POST");
    let authCode = "", configuredCodes = [];
    if (needSecret) {
      // 鑰匙照舊可放 ?secret=；發布清單工具改放 X-Alumi-Secret 標頭，
      // 避免鑰匙進 URL 被記錄。兩種都只比對已設分碼鑰匙。
      const secret = req.headers.get("X-Alumi-Secret")
        || url.searchParams.get("secret") || "";
      // 每碼一把鑰匙：WAKE_SECRET=CLAUDE-3、WAKE_SECRET_<碼>=該碼
      const keys = { "CLAUDE-3": env.WAKE_SECRET };
      for (const k of Object.keys(env))
        if (k.startsWith("WAKE_SECRET_") && env[k]
            && k !== "WAKE_SECRET_LIMU_SHA256")
          keys[k.slice(12).replace(/_/g, "-")] = env[k];
      configuredCodes = Object.entries(keys)
        .filter(([, key]) => !!key).map(([code]) => code);
      const limuHash = typeof env.WAKE_SECRET_LIMU_SHA256 === "string"
        ? env.WAKE_SECRET_LIMU_SHA256.trim().toLowerCase() : "";
      const limuHashValid = /^[0-9a-f]{64}$/.test(limuHash);
      if (limuHashValid && !configuredCodes.includes("LIMU"))
        configuredCodes.push("LIMU");
      for (const [code, key] of Object.entries(keys))
        if (key && secret && timingSafeEqual(secret, key)) authCode = code;
      if (!authCode && secret && limuHashValid
          && timingSafeEqual(await sha256Hex(secret), limuHash))
        authCode = "LIMU";
      if (!authCode) return new Response("unauthorized", { status: 401 });
    }
    const id = env.WAKE_ROOM.idFromName("main");
    const headers = new Headers(req.headers);
    headers.delete("X-Alumi-Auth-Code"); // 外部偽造的標頭一律丟掉
    headers.delete("X-Alumi-Codes");
    headers.delete("X-Alumi-Secret"); // 鑰匙不往 DO 傳、不落任何記錄
    if (authCode) headers.set("X-Alumi-Auth-Code", authCode);
    if (configuredCodes.length)
      headers.set("X-Alumi-Codes", configuredCodes.join(","));
    return env.WAKE_ROOM.get(id).fetch(new Request(req, { headers }));
  }
};
