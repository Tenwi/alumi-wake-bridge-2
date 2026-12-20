// 同步喚醒橋中繼 v3（2026-12-20 速度定案）：ack 不經 AI。
// 根因：三字 early 首聲若經 LLM worker 轉一圈（啟動+思考+工具），
// 實測 10–32 秒，商品無法推出。v3 新增 ack 通道：
//   App POST /wake (early) → 守護長輪詢 GET /wake 看到 → 守護腳本
//   立刻 POST /ack?secret=... {session} → App 每 500ms GET /ack?session=
//   看到 ack 就播本地首聲「收到了，我在聽」。全程不啟動 AI、不經 Drive、
//   不燒 AI 額度，首聲目標約 3 秒（3字0.6+POST0.5+守護≤1+ack0.5+輪詢0.5）。
// 完整佇列訊號照舊喚醒 AI 處理內容後補。
// 部署：取代 v1 Worker 程式碼即可，WAKE_SECRET 與 WAKE_KV 綁定不變，
// App 中繼網址不變（.../wake），ack 網址由 App/守護自動推導（.../ack）。
export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (req.method === "POST" && url.pathname === "/wake") {
      const body = await req.text();
      let data;
      try { data = JSON.parse(body); } catch { return new Response("bad json", {status:400}); }
      if (data.type !== "alumi_wake") return new Response("bad type", {status:400});
      data.received_at = Date.now();
      await env.WAKE_KV.put("last", JSON.stringify(data));
      return Response.json({ok:true, received_at:data.received_at});
    }
    if (req.method === "GET" && url.pathname === "/wake") {
      if (url.searchParams.get("secret") !== env.WAKE_SECRET)
        return new Response("unauthorized", {status:401});
      const last = await env.WAKE_KV.get("last");
      return new Response(last || "{}", {headers:{"Content-Type":"application/json"}});
    }
    // 守護腳本看到 early 訊號後立刻 ack（需 secret，只有守護能 ack）
    if (req.method === "POST" && url.pathname === "/ack") {
      if (url.searchParams.get("secret") !== env.WAKE_SECRET)
        return new Response("unauthorized", {status:401});
      let data;
      try { data = JSON.parse(await req.text()); } catch { return new Response("bad json", {status:400}); }
      if (!data.session) return new Response("no session", {status:400});
      await env.WAKE_KV.put("ack:" + data.session,
        JSON.stringify({session:data.session, ack_at:Date.now()}),
        {expirationTtl: 600});
      return Response.json({ok:true});
    }
    // App 輪詢 ack：只回該 session 是否已被守護看到，不洩漏其他資訊
    if (req.method === "GET" && url.pathname === "/ack") {
      const session = url.searchParams.get("session") || "";
      if (!session) return Response.json({ack:false});
      const v = await env.WAKE_KV.get("ack:" + session);
      return Response.json(v ? {ack:true, ...JSON.parse(v)} : {ack:false});
    }
    return new Response("alumi wake bridge ok", {status:200});
  }
};
