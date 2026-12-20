// 姐姐聲音同步喚醒中繼（Cloudflare Workers 免費版，免綁卡）
// App POST /wake 帶訊號（只帶佇列檔名/專用碼/序號雜湊，不存錄音）；
// 雲端 AI GET /wake?secret=... 查最新訊號，被喚醒才處理，省額度。
export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (req.method === "POST" && url.pathname === "/wake") {
      let data;
      try { data = JSON.parse(await req.text()); }
      catch { return new Response("bad json", { status: 400 }); }
      if (data.type !== "alumi_wake") return new Response("bad type", { status: 400 });
      data.received_at = Date.now();
      await env.WAKE_KV.put("last", JSON.stringify(data));
      return Response.json({ ok: true });
    }
    if (req.method === "GET" && url.pathname === "/wake") {
      if (!env.WAKE_SECRET || url.searchParams.get("secret") !== env.WAKE_SECRET)
        return new Response("unauthorized", { status: 401 });
      const last = await env.WAKE_KV.get("last");
      return new Response(last || "{}", { headers: { "Content-Type": "application/json" } });
    }
    return new Response("alumi wake bridge ok", { status: 200 });
  }
};
