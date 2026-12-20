// 同步喚醒橋中繼 v2：Cloudflare Durable Object（免費版 SQLite-backed，免綁卡）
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
  async fetch(req) {
    const url = new URL(req.url);
    if (req.method === "POST" && url.pathname === "/wake") {
      let data;
      try { data = JSON.parse(await req.text()); }
      catch { return new Response("bad json", { status: 400 }); }
      if (data.type !== "alumi_wake")
        return new Response("bad type", { status: 400 });
      data.received_at = Date.now();
      await this.ctx.storage.put("last", data);
      const msg = JSON.stringify(data);
      for (const ws of this.ctx.getWebSockets()) {
        try { ws.send(msg); } catch {}
      }
      for (const w of [...this.waiters]) { this.waiters.delete(w); w(data); }
      return Response.json({ ok: true, received_at: data.received_at });
    }
    if (req.method === "GET" && url.pathname === "/ws") {
      if (req.headers.get("Upgrade") !== "websocket")
        return new Response("expected websocket", { status: 426 });
      const pair = new WebSocketPair();
      this.ctx.acceptWebSocket(pair[1]); // hibernation API
      const last = await this.ctx.storage.get("last");
      if (last) pair[1].send(JSON.stringify(last));
      return new Response(null, { status: 101, webSocket: pair[0] });
    }
    if (req.method === "GET" && url.pathname === "/wake") {
      const since = Number(url.searchParams.get("since") || 0);
      const wait = Math.min(25, Math.max(0,
        Number(url.searchParams.get("wait") || 0)));
      const last = await this.ctx.storage.get("last");
      if (last && last.received_at > since)
        return Response.json(last);
      if (!wait) return Response.json(last || {});
      const data = await new Promise((resolve) => {
        const timer = setTimeout(() => {
          this.waiters.delete(resolve); resolve(null);
        }, wait * 1000);
        this.waiters.add((d) => { clearTimeout(timer); resolve(d); });
      });
      return Response.json(data || {});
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
    if (url.pathname !== "/wake" && url.pathname !== "/ws" && url.pathname !== "/ack")
      return new Response("alumi wake bridge ok", { status: 200 });
    const needSecret = url.pathname === "/ws" ||
      (url.pathname === "/wake" && req.method === "GET") ||
      (url.pathname === "/ack" && req.method === "POST");
    if (needSecret &&
        (!env.WAKE_SECRET || url.searchParams.get("secret") !== env.WAKE_SECRET))
      return new Response("unauthorized", { status: 401 });
    const id = env.WAKE_ROOM.idFromName("main");
    return env.WAKE_ROOM.get(id).fetch(req);
  }
};
