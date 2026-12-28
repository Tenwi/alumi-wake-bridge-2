// 同步喚醒橋中繼 v17（鈴擴到阿魯米＋v16一顆鈴最小驗證＋v15一次性票證wss＋v14 https雙向通道＋v13邀請專屬保存＋v12邀請廣播＋v11線上更新清單＋v10群組雙向通話＋v9雙向來電＋v8 AI互打＋v7雙向＋v6分碼，2026-12-23）：
// v17（2026-12-28 使用者拍板先中繼地基、里穆統籌：鈴從只叫里穆
//   擴到阿魯米）：recipient 允許 "limu"/"alumi"（其他仍 400
//   bad_recipient），鈴存 recipient；60 秒合併與 pending 查詢按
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
//   POST /duplex/ai-invite?to=<目標AI碼>&session=<id>&secret=<自己的鑰匙>
//   發起者須已在 GROUP-ALL 同 session 房內（member=authCode），中繼廣播
//   type=alumi_ai_duplex、code=to（visible 只推目標 AI，第三人收不到、
//   不響使用者手機、不存手機來電邀請），帶 from/session/room/expires_at
//   （120 秒逾時失效）；目標守護 /wake 長輪詢收到 wake 後進群房接聽。
//   to 沒設鑰匙 409、to=自己 400、發起者不在房 409、目標已在房回 already_present。
// 線上更新清單（修 App 預設讀中繼 /update.json 但舊版無此路由、HTTPS 永遠讀不到）：
//   GET  /update.json 公開免鑰匙，回已發布清單（DO storage "update_manifest"，
//        Cache-Control: no-store）；還沒發布回 404 JSON
//        {ok:false,error:"no_update_manifest"}，App 收到會自動退回 Drive 共用夾軌道。
//   POST /update.json 帶任一已設分碼鑰匙才能發布（?secret=<自己的鑰匙> 或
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
//   AI 連 /duplex?role=ai&code=<自己的碼>&session=<隨機>&serial_hash=<手機雜湊>&secret=<自己的鑰匙>
//   中繼存來電邀請（90 秒有效）並喚醒手機長輪詢：
//   GET  /duplex/invite?serial_hash=<手機雜湊>&since=<ms>&wait=25（App 背景守望，任何專用碼都收）
//   手機自己響鈴顯示是誰打來，使用者按接聽才連 /duplex?role=phone 同 session
//   （免接聽授權開時自動接）；拒絕 POST /duplex/decline?serial_hash=&session=
//   通知 AI 並清除邀請。AI 掛斷/逾時邀請自動失效，不響舊來電。
// v8 基礎（AI互打 /call＋/codes，2026-12-21）：
// AI互打：里穆/哥哥/小黑三人互打，送包指定打給誰、進對方佇列叫醒對方：
//   POST /call?to=<對方專用碼>&name=<call.zip>&secret=<自己的鑰匙>  body=zip包
//   寄件人 from 由中繼依鑰匙判定（authCode），參數/標頭寫的 from 一律不信、不能冒充；
//   包存進對方佇列（code=to），喚醒訊號 type=alumi_call 只推給對方；
//   對方用既有 /wake 長輪詢或巡查 /queue/list 看到（meta 帶 from/to），
//   GET /queue?name= 下載、DELETE 取走；回打同法 POST /call?to=<原寄件人>。
//   第三人 list 看不到、GET/DELETE 404、喚醒不推＝不能互聽；寄件人自己也看不到
//   已送出的包（to=自己或 GROUP-ALL 群通除外，群通是明示全員可見）。
//   to 沒設鑰匙的碼回 409（對方還沒接入，不假裝送達）；錯鑰匙 401。
//   GET /codes?secret=<自己的鑰匙> 只回哪些專用碼已設鑰匙（不回鑰匙值），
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
//   GET  /wake?secret=<自己的鑰匙>&since=<ms>&wait=25   長輪詢等喚醒（秒級）
//   GET  /queue/list?secret=<自己的鑰匙>                只列自己的佇列
//   GET  /queue?name=<檔名>&secret=<自己的鑰匙>          下載（別人的回 404）
//   DELETE /queue?name=<檔名>&secret=<自己的鑰匙>        取走後刪
//   POST /reply?name=<reply.zip>&serial_hash=<手機雜湊>&secret=<自己的鑰匙>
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
// 接口與 v1 相容：App POST /wake；AI GET /wake?secret= 查最新。
// 新增：GET /wake?secret=&since=<ms>&wait=<秒> 伺服器長輪詢（最長 25 秒，
//   有新訊號立刻回、沒有就掛著等，1 次請求等 25 秒，省請求額度）；
//   GET /ws?secret= WebSocket 長連接，訊號到即推（最短路徑）。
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
    this.bellWaiters = new Set(); // v16 一顆鈴長輪詢 {since,resolve}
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
  bellRecipient(b) { return b && b.recipient === "alumi" ? "alumi" : "limu"; }
  latestPendingBell(bells, since, now, recipient) {
    return bells.find((b) => b.status === "pending"
      && b.expires_at > now && b.received_at > since
      && (!recipient || this.bellRecipient(b) === recipient)) || null;
  }
  wakeBellWaiters(bell) {
    for (const w of [...this.bellWaiters]) {
      if (bell.received_at <= w.since) continue;
      this.bellWaiters.delete(w); w.resolve(bell);
    }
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
    // v17 一顆鈴：POST /bell 按鈴（聊天室伺服器送；不需 secret，
    // 同 POST /wake 信任等級）。叫里穆/阿魯米、去重、60 秒合併
    // 按 recipient 分開防濫用。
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
      if (data.recipient !== "limu" && data.recipient !== "alumi")
        return Response.json({ ok: false, error: "bad_recipient" },
          { status: 400 });
      if (typeof data.id !== "string"
          || !/^[A-Za-z0-9-]{8,64}$/.test(data.id))
        return Response.json({ ok: false, error: "bad_id" },
          { status: 400 });
      const now = Date.now();
      const existing = await this.ctx.storage.get("bell:" + data.id);
      if (existing)
        return Response.json({ ok: true, deduped: true,
          id: existing.id, bell: existing, server_at_ms: now });
      const bells = await this.bellList();
      const pending = this.latestPendingBell(bells, 0, now, data.recipient);
      if (pending && now - pending.received_at <= 60000)
        return Response.json({ ok: true, merged: true,
          id: pending.id, bell: pending, server_at_ms: now });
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
        received_at: now, expires_at: now + 120000,
        status: "pending", test: data.test === true };
      await this.ctx.storage.put("bell:" + bell.id, bell);
      await this.pruneBells(now);
      this.wakeBellWaiters(bell);
      return Response.json({ ok: true, id: bell.id, bell,
        server_at_ms: now });
    }
    // v16 一顆鈴：GET /bell 姐姐 App 背景長輪詢收鈴（serial_hash 只驗格式）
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
          && recipParam !== "alumi")
        return Response.json({ ok: false, error: "bad_recipient" },
          { status: 400 });
      const view = (b) => b ? { id: b.id,
        recipient: this.bellRecipient(b),
        pressed_at: b.pressed_at, received_at: b.received_at,
        expires_at: b.expires_at, test: b.test === true,
        status: b.status } : null;
      let bell = this.latestPendingBell(
        await this.bellList(), since, Date.now(), recipParam);
      if (!bell && wait) {
        bell = await new Promise((resolve) => {
          const waiter = { since, resolve: (b) => {
            clearTimeout(timer); resolve(b); } };
          const timer = setTimeout(() => {
            this.bellWaiters.delete(waiter); resolve(null);
          }, wait * 1000);
          this.bellWaiters.add(waiter);
        });
        // 醒來再確認仍 pending 未過期（已被 ack/過期就不重複交付）
        if (bell) bell = this.latestPendingBell(
          await this.bellList(), since, Date.now(), recipParam);
      }
      return Response.json({ ok: true, bell: view(bell),
        server_at_ms: Date.now() });
    }
    // v16 一顆鈴：POST /bell/ack 姐姐回報收到＋已送 /wake（或失敗）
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
      if (bell.status === "acked" || bell.status === "failed")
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
      bell.expired = bell.expires_at <= now;
      bell.status = data.wake_ok === false ? "failed" : "acked";
      await this.ctx.storage.put("bell:" + bell.id, bell);
      return Response.json({ ok: true, id: bell.id, bell,
        server_at_ms: now });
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
        || url.pathname === "/bell/log")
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
      const pair = new WebSocketPair();
      this.ctx.acceptWebSocket(pair[1], [authCode]); // hibernation API＋分碼標籤
      const last = await this.newestFor(authCode);
      if (last) pair[1].send(JSON.stringify(last));
      return new Response(null, { status: 101, webSocket: pair[0] });
    }
    if (req.method === "GET" && url.pathname === "/wake") {
      const since = Number(url.searchParams.get("since") || 0);
      const wait = Math.min(25, Math.max(0,
        Number(url.searchParams.get("wait") || 0)));
      const newest = await this.newestFor(authCode, since);
      if (newest && newest.received_at > since) return Response.json(newest);
      if (!wait) return Response.json(newest || {});
      const data = await new Promise((resolve) => {
        const waiter = { code: authCode, resolve: (d) => {
          clearTimeout(timer); resolve(d); } };
        const timer = setTimeout(() => {
          this.waiters.delete(waiter); resolve(null);
        }, wait * 1000);
        this.waiters.add(waiter);
      });
      return Response.json(data || {});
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
    // AI互打：POST /call?to=<對方碼>&name=<call.zip>&secret=<自己的鑰匙>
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

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (!["/wake","/bell","/bell/ack","/bell/log","/ws","/duplex","/duplex/invite","/duplex/ai-invite","/duplex/ticket","/duplex/decline","/duplex/https/join","/duplex/https/poll","/duplex/https/send","/duplex/https/leave","/ack","/queue","/queue/list","/reply","/reply/list","/call","/codes","/update.json"].includes(url.pathname))
      return new Response("alumi wake bridge ok", { status: 200 });
    const needSecret = url.pathname === "/ws" ||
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
        if (k.startsWith("WAKE_SECRET_") && env[k])
          keys[k.slice(12).replace(/_/g, "-")] = env[k];
      configuredCodes = Object.entries(keys)
        .filter(([, key]) => !!key).map(([code]) => code);
      for (const [code, key] of Object.entries(keys))
        if (key && secret === key) authCode = code;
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
