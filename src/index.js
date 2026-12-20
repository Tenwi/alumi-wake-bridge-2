// 同步喚醒橋中繼 v6（50版分碼分流，2026-12-20 里穆也要中繼、阿魯穆指示）：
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
    // 心跳自動回應，不喚醒休眠中的 DO、不計費
    this.ctx.setWebSocketAutoResponse(
      new WebSocketRequestResponsePair("ping", "pong"));
  }
  // 分碼可見性：自己的碼、群通、沒帶碼舊包只給 CLAUDE-3
  visible(code, authCode) {
    return !code ? authCode === "CLAUDE-3"
      : code === authCode || code === "GROUP-ALL";
  }
  broadcast(data) {
    const msg = JSON.stringify(data);
    for (const ws of this.ctx.getWebSockets()) {
      const tags = this.ctx.getTags ? this.ctx.getTags(ws) : [];
      if (!this.visible(data.code, tags[0] || "CLAUDE-3")) continue;
      try { ws.send(msg); } catch {}
    }
    for (const w of [...this.waiters]) {
      if (!this.visible(data.code, w.code)) continue;
      this.waiters.delete(w); w.resolve(data);
    }
  }
  async fetch(req) {
    const authCode = req.headers.get("X-Alumi-Auth-Code") || "CLAUDE-3";
    const url = new URL(req.url);
    if (req.method === "POST" && url.pathname === "/wake") {
      let data;
      try { data = JSON.parse(await req.text()); }
      catch { return new Response("bad json", { status: 400 }); }
      if (data.type !== "alumi_wake")
        return new Response("bad type", { status: 400 });
      data.received_at = Date.now();
      await this.ctx.storage.put("last", data);
      this.broadcast(data);
      return Response.json({ ok: true, received_at: data.received_at });
    }
    if (req.method === "GET" && url.pathname === "/ws") {
      if (req.headers.get("Upgrade") !== "websocket")
        return new Response("expected websocket", { status: 426 });
      const pair = new WebSocketPair();
      this.ctx.acceptWebSocket(pair[1], [authCode]); // hibernation API＋分碼標籤
      const last = await this.ctx.storage.get("last");
      if (last && this.visible(last.code, authCode))
        pair[1].send(JSON.stringify(last));
      return new Response(null, { status: 101, webSocket: pair[0] });
    }
    if (req.method === "GET" && url.pathname === "/wake") {
      const since = Number(url.searchParams.get("since") || 0);
      const wait = Math.min(25, Math.max(0,
        Number(url.searchParams.get("wait") || 0)));
      const last = await this.ctx.storage.get("last");
      if (last && last.received_at > since && this.visible(last.code, authCode))
        return Response.json(last);
      if (!wait) return Response.json(
        last && this.visible(last.code, authCode) ? last : {});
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
    const putPkg = async (kind, name, hash, buf, code) => {
      const chunks = Math.ceil(buf.byteLength / CHUNK);
      for (let i = 0; i < chunks; i++)
        await this.ctx.storage.put(kind + ":" + name + ":" + i,
          buf.slice(i * CHUNK, (i + 1) * CHUNK));
      await this.ctx.storage.put(kind + "meta:" + name,
        { name, hash, code: code || "", size: buf.byteLength, chunks, at: Date.now() });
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
      await this.ctx.storage.put("last", data);
      this.broadcast(data);
      return Response.json({ ok: true, name, size: buf.byteLength });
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
  async webSocketMessage(ws, message) { /* ping 已由 auto-response 處理 */ }
  async webSocketClose(ws) { try { ws.close(); } catch {} }
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (!["/wake","/ws","/ack","/queue","/queue/list","/reply","/reply/list"].includes(url.pathname))
      return new Response("alumi wake bridge ok", { status: 200 });
    const needSecret = url.pathname === "/ws" ||
      (url.pathname === "/wake" && req.method === "GET") ||
      (url.pathname === "/ack" && req.method === "POST") ||
      url.pathname === "/queue/list" ||
      (url.pathname === "/queue" && req.method !== "POST") ||
      (url.pathname === "/reply" && req.method === "POST");
    let authCode = "";
    if (needSecret) {
      const secret = url.searchParams.get("secret") || "";
      // 每碼一把鑰匙：WAKE_SECRET=CLAUDE-3、WAKE_SECRET_<碼>=該碼
      const keys = { "CLAUDE-3": env.WAKE_SECRET };
      for (const k of Object.keys(env))
        if (k.startsWith("WAKE_SECRET_") && env[k])
          keys[k.slice(12).replace(/_/g, "-")] = env[k];
      for (const [code, key] of Object.entries(keys))
        if (key && secret === key) authCode = code;
      if (!authCode) return new Response("unauthorized", { status: 401 });
    }
    const id = env.WAKE_ROOM.idFromName("main");
    const headers = new Headers(req.headers);
    headers.delete("X-Alumi-Auth-Code"); // 外部偽造的標頭一律丟掉
    if (authCode) headers.set("X-Alumi-Auth-Code", authCode);
    return env.WAKE_ROOM.get(id).fetch(new Request(req, { headers }));
  }
};
