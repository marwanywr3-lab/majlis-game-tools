// Majlis game tools API: utility endpoints + realtime rooms (Durable Objects).

const ALLOWED_ORIGINS = new Set([
  "https://majlis.marwanbarbood.com",
  "https://marwanywr3-lab.github.io",
]);
const CODE_ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const MAX_PLAYERS = 100;
const ROOM_TTL_MS = 12 * 60 * 60 * 1000;
const HOST_ACTIONS = new Set([
  "buzzer.open", "buzzer.reset", "buzzer.close",
  "vote.set", "vote.open", "vote.close", "vote.reveal", "vote.reset",
  "answer.set", "answer.open", "answer.close", "answer.reveal", "answer.reset",
  "timer.set", "timer.start", "timer.pause", "timer.reset",
  "secret.assign", "secret.clear",
  "rps.open", "rps.close", "rps.reveal", "rps.reset",
  "score.adjust", "score.reset", "player.kick", "room.close",
]);
const PLAYER_ACTIONS = new Set(["buzz", "vote.cast", "answer.submit", "rps.choose"]);

function corsHeaders(request) {
  const origin = request.headers.get("Origin") || "";
  let allowed = "";
  if (ALLOWED_ORIGINS.has(origin)) allowed = origin;
  else if (/^https?:\/\/(localhost|127\.0\.0\.1)(:\d+)?$/.test(origin)) allowed = origin;
  const headers = {
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type, Accept, X-Host-Token, X-Player-Id, X-Player-Token",
    "Access-Control-Max-Age": "86400",
    Vary: "Origin",
  };
  if (allowed) headers["Access-Control-Allow-Origin"] = allowed;
  return headers;
}

function json(request, data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: {
      ...corsHeaders(request),
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
    },
  });
}

function errorJson(request, status, code, message) {
  return json(request, { ok: false, error: code, message }, status);
}

function randomInt(min, max) {
  const range = max - min + 1;
  const limit = Math.floor(0x100000000 / range) * range;
  const values = new Uint32Array(1);
  do crypto.getRandomValues(values); while (values[0] >= limit);
  return min + (values[0] % range);
}

function randomCode() {
  const bytes = new Uint8Array(6);
  crypto.getRandomValues(bytes);
  return [...bytes].map((b) => CODE_ALPHABET[b % CODE_ALPHABET.length]).join("");
}

function randomToken(bytes = 32) {
  const raw = new Uint8Array(bytes);
  crypto.getRandomValues(raw);
  let binary = "";
  for (const b of raw) binary += String.fromCharCode(b);
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

async function sha256(text) {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(String(text || "")));
  return [...new Uint8Array(digest)].map((b) => b.toString(16).padStart(2, "0")).join("");
}

function cleanText(value, max) {
  return String(value ?? "").replace(/[\u0000-\u001f\u007f]/g, " ").replace(/\s+/g, " ").trim().slice(0, max);
}
function cleanMultiline(value, max) {
  return String(value ?? "").replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g, "").trim().slice(0, max);
}
function cleanColor(value) {
  const color = String(value || "").trim();
  return /^#[0-9a-fA-F]{6}$/.test(color) ? color : "#ff5d8f";
}
function shuffle(list) {
  const a = [...list];
  for (let i = a.length - 1; i > 0; i--) {
    const j = randomInt(0, i);
    [a[i], a[j]] = [a[j], a[i]];
  }
  return a;
}

async function readJson(request) {
  const text = await request.text();
  if (text.length > 32768) throw Object.assign(new Error("too large"), { status: 413, code: "too_large" });
  if (!text.trim()) return {};
  try { return JSON.parse(text); }
  catch { throw Object.assign(new Error("bad json"), { status: 400, code: "bad_json" }); }
}

function freshRoom(code, hostName, hostTokenHash) {
  const now = Date.now();
  return {
    code, hostName: hostName || "المقدم", hostTokenHash,
    createdAt: now, updatedAt: now, closed: false, version: 1,
    players: [],
    buzzer: { status: "closed", round: 0, presses: [] },
    vote: { status: "idle", question: "", options: [], ballots: {} },
    answer: { status: "idle", prompt: "", submissions: [] },
    timer: { status: "idle", durationMs: 60000, remainingMs: 60000, endsAt: null },
    secret: { active: false, assignments: {}, assignedAt: null },
    rps: { status: "idle", choices: {} },
    rate: {},
  };
}

export class GameRoom {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this.room = null;
    // Answer the client's exact {"type":"ping"} keepalive without waking
    // the Durable Object. The client ignores pong payloads; the
    // webSocketMessage ping handler stays as a fallback. Online presence
    // comes from the socket attachment, so skipping the lastSeen update
    // on ping is harmless while the socket is open.
    try {
      if (ctx.setWebSocketAutoResponse && typeof WebSocketRequestResponsePair !== "undefined") {
        ctx.setWebSocketAutoResponse(
          new WebSocketRequestResponsePair('{"type":"ping"}', '{"type":"pong"}'),
        );
      }
    } catch {}
  }

  async load() {
    if (!this.room) this.room = (await this.ctx.storage.get("room")) || null;
    return this.room;
  }

  async save(broadcast = true) {
    this.room.updatedAt = Date.now();
    this.room.version = (this.room.version || 0) + 1;
    await this.ctx.storage.put("room", this.room);
    if (this.ctx.storage.setAlarm) {
      try { await this.ctx.storage.setAlarm(Date.now() + ROOM_TTL_MS); } catch {}
    }
    if (broadcast) this.broadcast();
  }

  async alarm() {
    const room = await this.load();
    if (!room) return;
    if (Date.now() - room.updatedAt >= ROOM_TTL_MS) {
      for (const ws of this.sockets()) { try { ws.close(1001, "room expired"); } catch {} }
      await this.ctx.storage.deleteAll();
      this.room = null;
    } else if (this.ctx.storage.setAlarm) {
      await this.ctx.storage.setAlarm(room.updatedAt + ROOM_TTL_MS);
    }
  }

  sockets() {
    try { return this.ctx.getWebSockets ? this.ctx.getWebSockets() : []; } catch { return []; }
  }

  attachment(ws) {
    try { return ws.deserializeAttachment() || {}; } catch { return {}; }
  }

  onlineIds() {
    const ids = new Set();
    for (const ws of this.sockets()) {
      const a = this.attachment(ws);
      if (a.role === "player" && a.playerId) ids.add(a.playerId);
    }
    const now = Date.now();
    for (const p of this.room?.players || []) {
      if (now - (p.lastSeen || 0) < 20000) ids.add(p.id);
    }
    return ids;
  }

  publicPlayer(p, online) {
    return {
      id: p.id, name: p.name, team: p.team || "", color: p.color,
      score: p.score || 0, online: online.has(p.id), joinedAt: p.joinedAt,
    };
  }

  sanitize(auth) {
    const room = this.room;
    const online = this.onlineIds();
    const byId = new Map(room.players.map((p) => [p.id, p]));
    const enrich = (playerId) => {
      const p = byId.get(playerId);
      return p ? { playerId, name: p.name, team: p.team || "", color: p.color } : { playerId, name: "لاعب غادر", team: "", color: "#999999" };
    };
    const isHost = auth.role === "host";
    const myId = auth.playerId || null;

    const voteCounts = room.vote.options.map((_, i) =>
      Object.values(room.vote.ballots).filter((v) => v === i).length);
    const rpsCounts = { rock: 0, paper: 0, scissors: 0 };
    for (const choice of Object.values(room.rps.choices)) if (choice in rpsCounts) rpsCounts[choice]++;

    const timer = { ...room.timer };
    if (timer.status === "running" && timer.endsAt) {
      timer.remainingMs = Math.max(0, timer.endsAt - Date.now());
    }

    return {
      ok: true,
      code: room.code,
      closed: room.closed,
      hostName: room.hostName,
      createdAt: room.createdAt,
      updatedAt: room.updatedAt,
      version: room.version,
      serverNow: Date.now(),
      me: { role: auth.role, playerId: myId },
      players: room.players.map((p) => this.publicPlayer(p, online)),
      buzzer: {
        status: room.buzzer.status,
        round: room.buzzer.round,
        presses: room.buzzer.presses.map((press, i) => ({
          ...enrich(press.playerId), rank: i + 1, at: press.at, deltaMs: press.deltaMs,
        })),
      },
      vote: {
        status: room.vote.status,
        question: room.vote.question,
        options: room.vote.options,
        totalVotes: Object.keys(room.vote.ballots).length,
        ownVote: myId && myId in room.vote.ballots ? room.vote.ballots[myId] : null,
        counts: isHost || room.vote.status === "revealed" ? voteCounts : null,
        ballots: isHost
          ? Object.entries(room.vote.ballots).map(([playerId, option]) => ({ ...enrich(playerId), option }))
          : null,
      },
      answer: {
        status: room.answer.status,
        prompt: room.answer.prompt,
        totalAnswers: room.answer.submissions.length,
        ownAnswer: myId
          ? (room.answer.submissions.find((s) => s.playerId === myId)?.text ?? null)
          : null,
        submissions: isHost || room.answer.status === "revealed"
          ? room.answer.submissions.map((s) => ({ ...enrich(s.playerId), text: s.text, at: s.at }))
          : null,
      },
      timer,
      secret: {
        active: room.secret.active,
        assignedCount: Object.keys(room.secret.assignments).length,
        ownSecret: myId ? (room.secret.assignments[myId] ?? null) : null,
      },
      rps: {
        status: room.rps.status,
        totalChoices: Object.keys(room.rps.choices).length,
        ownChoice: myId ? (room.rps.choices[myId] ?? null) : null,
        counts: isHost || room.rps.status === "revealed" ? rpsCounts : null,
        choices: isHost || room.rps.status === "revealed"
          ? Object.entries(room.rps.choices).map(([playerId, choice]) => ({ ...enrich(playerId), choice }))
          : null,
      },
    };
  }

  broadcast() {
    if (!this.room) return;
    for (const ws of this.sockets()) {
      const a = this.attachment(ws);
      const auth = a.role === "host" ? { role: "host" } : { role: "player", playerId: a.playerId };
      // Skip sockets for kicked players.
      if (auth.role === "player" && !this.room.players.some((p) => p.id === auth.playerId)) continue;
      try { ws.send(JSON.stringify({ type: "state", state: this.sanitize(auth) })); } catch {}
    }
  }

  async authenticate(request, url) {
    const room = this.room;
    const hostToken = request.headers.get("X-Host-Token") || url.searchParams.get("hostToken") || "";
    if (hostToken && (await sha256(hostToken)) === room.hostTokenHash) return { role: "host" };
    const playerId = request.headers.get("X-Player-Id") || url.searchParams.get("playerId") || "";
    const playerToken = request.headers.get("X-Player-Token") || url.searchParams.get("playerToken") || "";
    const player = room.players.find((p) => p.id === playerId);
    if (player && playerToken && (await sha256(playerToken)) === player.tokenHash) {
      return { role: "player", playerId: player.id, player };
    }
    return null;
  }

  rateLimit(key, limit = 180, windowMs = 60000) {
    const now = Date.now();
    if (Object.keys(this.room.rate).length > 500) this.room.rate = {};
    const list = (this.room.rate[key] || []).filter((t) => now - t < windowMs);
    if (list.length >= limit) return false;
    list.push(now);
    this.room.rate[key] = list;
    return true;
  }

  async fetch(request) {
    const url = new URL(request.url);
    const path = url.pathname;

    // Internal init, only reachable through the Worker stub.
    if (path === "/__init" && request.method === "POST") {
      const existing = await this.load();
      if (existing && !existing.closed) return json(request, { ok: false, error: "collision" }, 409);
      // Reusing a closed room's code: drop any lingering sockets from the old room.
      for (const ws of this.sockets()) { try { ws.close(1001, "room replaced"); } catch {} }
      const body = await readJson(request);
      this.room = freshRoom(
        cleanText(body.code, 6).toUpperCase(),
        cleanText(body.hostName, 40),
        String(body.hostTokenHash || ""),
      );
      await this.save(false);
      return json(request, { ok: true, state: this.sanitize({ role: "host" }) }, 201);
    }

    const room = await this.load();
    if (!room) return errorJson(request, 404, "room_not_found", "الغرفة غير موجودة أو انتهت.");

    const match = path.match(/^\/rooms\/([A-Za-z0-9]{6})\/(join|state|action|ws)$/);
    if (!match || match[1].toUpperCase() !== room.code) {
      return errorJson(request, 404, "not_found", "المسار غير موجود.");
    }
    const kind = match[2];

    if (kind === "join" && request.method === "POST") return this.join(request);
    if (kind === "ws") return this.websocket(request, url);

    const auth = await this.authenticate(request, url);
    if (!auth) return errorJson(request, 401, "unauthorized", "الجلسة غير صالحة أو انتهت. ادخل الغرفة من جديد.");

    if (kind === "state" && request.method === "GET") {
      if (auth.role === "player") auth.player.lastSeen = Date.now();
      return json(request, { ok: true, state: this.sanitize(auth) });
    }
    if (kind === "action" && request.method === "POST") return this.action(request, auth);
    return errorJson(request, 405, "method_not_allowed", "طريقة غير مدعومة.");
  }

  async join(request) {
    const room = this.room;
    if (room.closed) return errorJson(request, 410, "room_closed", "هذه الغرفة مغلقة.");
    if (room.players.length >= MAX_PLAYERS) {
      return errorJson(request, 403, "room_full", "الغرفة ممتلئة.");
    }
    const body = await readJson(request);
    let name = cleanText(body.name, 40);
    if (!name) return errorJson(request, 400, "name_required", "اكتب اسم اللاعب أو الفريق.");
    const team = cleanText(body.team, 40);
    // Graceful duplicate handling: suffix instead of rejecting.
    const taken = new Set(room.players.map((p) => p.name.toLowerCase()));
    if (taken.has(name.toLowerCase())) {
      let n = 2;
      while (taken.has(`${name} (${n})`.toLowerCase())) n++;
      name = `${name} (${n})`;
    }
    const playerId = randomToken(12);
    const playerToken = randomToken(32);
    const player = {
      id: playerId, name, team, color: cleanColor(body.color),
      tokenHash: await sha256(playerToken), score: 0,
      joinedAt: Date.now(), lastSeen: Date.now(),
    };
    room.players.push(player);
    await this.save();
    return json(request, {
      ok: true, playerId, playerToken,
      state: this.sanitize({ role: "player", playerId }),
    }, 201);
  }

  async websocket(request, url) {
    if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
      return errorJson(request, 426, "upgrade_required", "يلزم اتصال WebSocket.");
    }
    const auth = await this.authenticate(request, url);
    if (!auth) return errorJson(request, 401, "unauthorized", "الجلسة غير صالحة أو انتهت.");
    if (auth.role === "player") auth.player.lastSeen = Date.now();
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ role: auth.role, playerId: auth.playerId || null });
    server.send(JSON.stringify({ type: "state", state: this.sanitize(auth) }));
    this.broadcast();
    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, message) {
    const room = await this.load();
    if (!room) return;
    const a = this.attachment(ws);
    const auth = a.role === "host" ? { role: "host" } : { role: "player", playerId: a.playerId };
    if (auth.role === "player") {
      const player = room.players.find((p) => p.id === auth.playerId);
      if (!player) { try { ws.close(1008, "kicked"); } catch {} return; }
      player.lastSeen = Date.now();
    }
    let type = "";
    try { type = JSON.parse(String(message))?.type || ""; } catch {}
    if (type === "ping") {
      try { ws.send(JSON.stringify({ type: "pong", serverNow: Date.now() })); } catch {}
    }
  }

  async webSocketClose() { this.broadcast(); }
  async webSocketError() { this.broadcast(); }

  async action(request, auth) {
    const room = this.room;
    const body = await readJson(request);
    const type = cleanText(body.type, 40);
    const rateKey = auth.role === "host" ? "host" : `p:${auth.playerId}`;
    if (!this.rateLimit(rateKey)) {
      return errorJson(request, 429, "rate_limited", "طلبات كثيرة بسرعة. انتظر قليلًا.");
    }
    if (type === "ping") {
      if (auth.role === "player") auth.player.lastSeen = Date.now();
      return json(request, { ok: true, state: this.sanitize(auth) });
    }
    if (HOST_ACTIONS.has(type) && auth.role !== "host") {
      return errorJson(request, 403, "host_only", "هذا الإجراء للمقدم فقط.");
    }
    if (PLAYER_ACTIONS.has(type) && auth.role !== "player") {
      return errorJson(request, 403, "player_only", "هذا الإجراء للاعبين فقط.");
    }
    if (!HOST_ACTIONS.has(type) && !PLAYER_ACTIONS.has(type)) {
      return errorJson(request, 400, "unknown_action", "إجراء غير معروف.");
    }
    if (room.closed && type !== "room.close") {
      return errorJson(request, 410, "room_closed", "هذه الغرفة مغلقة.");
    }
    if (auth.role === "player") auth.player.lastSeen = Date.now();

    const bad = (msg) => errorJson(request, 400, "bad_request", msg);
    const conflict = (code, msg) => errorJson(request, 409, code, msg);

    switch (type) {
      case "buzz": {
        if (room.buzzer.status !== "open") {
          return conflict("buzzer_closed", "الجرس مغلق الآن.");
        }
        if (room.buzzer.presses.some((p) => p.playerId === auth.playerId)) {
          return json(request, { ok: true, duplicate: true, state: this.sanitize(auth) });
        }
        const at = Date.now();
        const firstAt = room.buzzer.presses[0]?.at ?? at;
        room.buzzer.presses.push({ playerId: auth.playerId, at, deltaMs: at - firstAt });
        break;
      }
      case "buzzer.open":
        room.buzzer = { status: "open", round: room.buzzer.round + 1, presses: [] };
        break;
      case "buzzer.reset":
        room.buzzer = { status: "open", round: room.buzzer.round + 1, presses: [] };
        break;
      case "buzzer.close":
        room.buzzer.status = "closed";
        break;

      case "vote.set": {
        const options = (Array.isArray(body.options) ? body.options : [])
          .map((o) => cleanText(o, 80)).filter(Boolean).slice(0, 10);
        if (options.length < 2) return bad("أضف خيارين على الأقل للتصويت.");
        room.vote = {
          status: "closed",
          question: cleanText(body.question, 200),
          options, ballots: {},
        };
        break;
      }
      case "vote.open":
        if (room.vote.options.length < 2) return bad("حدّد سؤال التصويت وخياراته أولًا.");
        room.vote.status = "open";
        break;
      case "vote.close": room.vote.status = "closed"; break;
      case "vote.reveal": room.vote.status = "revealed"; break;
      case "vote.reset":
        room.vote = { status: "idle", question: "", options: [], ballots: {} };
        break;
      case "vote.cast": {
        if (room.vote.status !== "open") return conflict("vote_closed", "التصويت مغلق الآن.");
        const option = Number(body.option);
        if (!Number.isInteger(option) || option < 0 || option >= room.vote.options.length) {
          return bad("خيار التصويت غير صالح.");
        }
        room.vote.ballots[auth.playerId] = option;
        break;
      }

      case "answer.set":
        room.answer = {
          status: "closed",
          prompt: cleanText(body.prompt, 200),
          submissions: [],
        };
        break;
      case "answer.open": room.answer.status = "open"; break;
      case "answer.close": room.answer.status = "closed"; break;
      case "answer.reveal": room.answer.status = "revealed"; break;
      case "answer.reset":
        room.answer = { status: "idle", prompt: "", submissions: [] };
        break;
      case "answer.submit": {
        if (room.answer.status !== "open") return conflict("answer_closed", "استقبال الإجابات مغلق الآن.");
        const text = cleanMultiline(body.text, 500);
        if (!text) return bad("اكتب إجابتك أولًا.");
        const existing = room.answer.submissions.find((s) => s.playerId === auth.playerId);
        if (existing) { existing.text = text; existing.at = Date.now(); }
        else room.answer.submissions.push({ playerId: auth.playerId, text, at: Date.now() });
        break;
      }

      case "timer.set": {
        const ms = Number(body.durationMs ?? (Number(body.seconds) * 1000));
        if (!Number.isFinite(ms) || ms < 1000 || ms > 24 * 3600 * 1000) {
          return bad("مدة المؤقت غير صالحة.");
        }
        room.timer = { status: "idle", durationMs: Math.round(ms), remainingMs: Math.round(ms), endsAt: null };
        break;
      }
      case "timer.start": {
        const remaining = room.timer.status === "paused"
          ? room.timer.remainingMs
          : room.timer.durationMs;
        room.timer.status = "running";
        room.timer.remainingMs = remaining;
        room.timer.endsAt = Date.now() + remaining;
        break;
      }
      case "timer.pause":
        if (room.timer.status === "running" && room.timer.endsAt) {
          room.timer.remainingMs = Math.max(0, room.timer.endsAt - Date.now());
        }
        room.timer.status = "paused";
        room.timer.endsAt = null;
        break;
      case "timer.reset":
        room.timer = {
          status: "idle", durationMs: room.timer.durationMs,
          remainingMs: room.timer.durationMs, endsAt: null,
        };
        break;

      case "secret.assign": {
        const items = (Array.isArray(body.items) ? body.items : [])
          .map((o) => cleanText(o, 120)).filter(Boolean).slice(0, 200);
        if (!items.length) return bad("أضف كلمة أو دورًا واحدًا على الأقل.");
        if (!room.players.length) return bad("لا يوجد لاعبون بعد لتوزيع الأسرار عليهم.");
        const pool = shuffle(items);
        const assignments = {};
        room.players.forEach((p, i) => { assignments[p.id] = pool[i % pool.length]; });
        room.secret = { active: true, assignments, assignedAt: Date.now() };
        break;
      }
      case "secret.clear":
        room.secret = { active: false, assignments: {}, assignedAt: null };
        break;

      case "rps.open":
        room.rps = { status: "open", choices: {} };
        break;
      case "rps.close": room.rps.status = "closed"; break;
      case "rps.reveal": room.rps.status = "revealed"; break;
      case "rps.reset":
        room.rps = { status: "idle", choices: {} };
        break;
      case "rps.choose": {
        if (room.rps.status !== "open") return conflict("rps_closed", "اختيار حجر ورقة مقص مغلق الآن.");
        if (!["rock", "paper", "scissors"].includes(body.choice)) return bad("اختيار غير صالح.");
        room.rps.choices[auth.playerId] = body.choice;
        break;
      }

      case "score.adjust": {
        const player = room.players.find((p) => p.id === body.playerId);
        const delta = Number(body.delta);
        if (!player || !Number.isFinite(delta) || Math.abs(delta) > 100000) {
          return bad("تعديل النقاط غير صالح.");
        }
        player.score = Math.max(-1000000, Math.min(1000000, (player.score || 0) + Math.round(delta)));
        break;
      }
      case "score.reset":
        for (const p of room.players) {
          if (!body.playerId || p.id === body.playerId) p.score = 0;
        }
        break;

      case "player.kick": {
        const idx = room.players.findIndex((p) => p.id === body.playerId);
        if (idx === -1) return bad("اللاعب غير موجود.");
        const [removed] = room.players.splice(idx, 1);
        delete room.vote.ballots[removed.id];
        delete room.rps.choices[removed.id];
        delete room.secret.assignments[removed.id];
        room.answer.submissions = room.answer.submissions.filter((s) => s.playerId !== removed.id);
        room.buzzer.presses = room.buzzer.presses.filter((p) => p.playerId !== removed.id);
        await this.save();
        for (const ws of this.sockets()) {
          const a = this.attachment(ws);
          if (a.role === "player" && a.playerId === removed.id) {
            try {
              ws.send(JSON.stringify({ type: "kicked", message: "أخرجك المقدم من الغرفة." }));
              ws.close(1008, "kicked");
            } catch {}
          }
        }
        return json(request, { ok: true, state: this.sanitize(auth) });
      }

      case "room.close":
        room.closed = true;
        room.buzzer.status = "closed";
        break;
    }

    await this.save();
    return json(request, { ok: true, state: this.sanitize(auth) });
  }
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const path = url.pathname;

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders(request) });
    }

    if (path === "/" || path === "/health") {
      if (request.method !== "GET") return errorJson(request, 405, "method_not_allowed", "Method not allowed");
      return json(request, {
        ok: true,
        service: "party-game-tools",
        endpoints: ["/health", "/time", "/random?min=1&max=100", "/rooms"],
        rooms: true,
      });
    }
    if (path === "/time") {
      if (request.method !== "GET") return errorJson(request, 405, "method_not_allowed", "Method not allowed");
      const now = new Date();
      return json(request, { ok: true, iso: now.toISOString(), unixMs: now.getTime() });
    }
    if (path === "/random") {
      if (request.method !== "GET") return errorJson(request, 405, "method_not_allowed", "Method not allowed");
      let min = Number.parseInt(url.searchParams.get("min") ?? "1", 10);
      let max = Number.parseInt(url.searchParams.get("max") ?? "100", 10);
      if (!Number.isFinite(min)) min = 1;
      if (!Number.isFinite(max)) max = 100;
      if (min > max) [min, max] = [max, min];
      if (max - min > 1_000_000_000) return errorJson(request, 400, "range_too_large", "Range is too large");
      return json(request, { ok: true, min, max, value: randomInt(min, max) });
    }

    if (!env.GAME_ROOMS) {
      return errorJson(request, 503, "rooms_unavailable", "نظام الغرف غير مهيأ على الخادم بعد.");
    }

    if (path === "/rooms" && request.method === "POST") {
      let body = {};
      try { body = await readJson(request); }
      catch (e) { return errorJson(request, e.status || 400, e.code || "bad_json", "طلب غير صالح."); }
      const hostName = cleanText(body.hostName, 40) || "المقدم";
      for (let attempt = 0; attempt < 12; attempt++) {
        const code = randomCode();
        const hostToken = randomToken(32);
        const stub = env.GAME_ROOMS.get(env.GAME_ROOMS.idFromName(code));
        const res = await stub.fetch(new Request("https://game-room/__init", {
          method: "POST",
          headers: { "Content-Type": "application/json", Origin: request.headers.get("Origin") || "" },
          body: JSON.stringify({ code, hostName, hostTokenHash: await sha256(hostToken) }),
        }));
        if (res.status === 409) continue; // code collision, retry
        const data = await res.json().catch(() => ({}));
        if (!res.ok) return json(request, data, res.status);
        return json(request, { ok: true, code, hostToken, state: data.state }, 201);
      }
      return errorJson(request, 503, "code_unavailable", "تعذر إنشاء رمز غرفة الآن. حاول مرة أخرى.");
    }

    const roomMatch = path.match(/^\/rooms\/([A-Za-z0-9]{6})\/(join|state|action|ws)$/);
    if (roomMatch) {
      const code = roomMatch[1].toUpperCase();
      const stub = env.GAME_ROOMS.get(env.GAME_ROOMS.idFromName(code));
      // Forward as-is (headers, body, WebSocket upgrade) to the room object.
      return stub.fetch(request);
    }

    return errorJson(request, 404, "not_found", "Not found");
  },
};
