const corsHeaders = {
  "Access-Control-Allow-Origin": "*",
  "Access-Control-Allow-Methods": "GET, OPTIONS",
  "Access-Control-Allow-Headers": "Content-Type, Accept",
  "Access-Control-Max-Age": "86400",
};

function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: {
      ...corsHeaders,
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
    },
  });
}

function randomInt(min, max) {
  const range = max - min + 1;
  const limit = Math.floor(0x100000000 / range) * range;
  const values = new Uint32Array(1);
  do {
    crypto.getRandomValues(values);
  } while (values[0] >= limit);
  return min + (values[0] % range);
}

export default {
  async fetch(request) {
    const url = new URL(request.url);

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders });
    }
    if (request.method !== "GET") {
      return json({ ok: false, error: "Method not allowed" }, 405);
    }

    if (url.pathname === "/" || url.pathname === "/health") {
      return json({
        ok: true,
        service: "party-game-tools",
        endpoints: ["/health", "/time", "/random?min=1&max=100"],
      });
    }

    if (url.pathname === "/time") {
      const now = new Date();
      return json({ ok: true, iso: now.toISOString(), unixMs: now.getTime() });
    }

    if (url.pathname === "/random") {
      let min = Number.parseInt(url.searchParams.get("min") ?? "1", 10);
      let max = Number.parseInt(url.searchParams.get("max") ?? "100", 10);
      if (!Number.isFinite(min)) min = 1;
      if (!Number.isFinite(max)) max = 100;
      if (min > max) [min, max] = [max, min];
      if (max - min > 1_000_000_000) {
        return json({ ok: false, error: "Range is too large" }, 400);
      }
      return json({ ok: true, min, max, value: randomInt(min, max) });
    }

    return json({ ok: false, error: "Not found" }, 404);
  },
};
