// Fire Strike: servidor das partidas (Cloudflare Workers + Durable Objects).
// Cada partida vira uma "sala" na memória. Nada é gravado em disco.
import { DurableObject } from "cloudflare:workers";

export default {
  async fetch(request, env) {
    const m = new URL(request.url).pathname.match(/^\/m\/([A-Za-z0-9_-]{1,64})$/);
    if (!m) return new Response("Servidor Fire Strike online");
    if (request.headers.get("Upgrade") !== "websocket") return new Response("Use WebSocket", { status: 426 });
    return env.MY_DURABLE_OBJECT.getByName(m[1]).fetch(request);
  },
};

const BAD = ["__proto__", "constructor", "prototype"];
const parts = (p) => String(p || "").split("/").filter(Boolean);
const related = (a, b) => a === b || a.startsWith(b + "/") || b.startsWith(a + "/");

export class MyDurableObject extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.tree = {};
    this.clients = new Map(); // socket -> { subs, od }
  }

  async fetch() {
    if (this.clients.size >= 24) return new Response("Sala cheia", { status: 429 });
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    this.clients.set(server, { subs: new Map(), od: new Set() });
    server.addEventListener("message", (e) => this.onMessage(server, e.data));
    const bye = () => this.onClose(server);
    server.addEventListener("close", bye);
    server.addEventListener("error", bye);
    return new Response(null, { status: 101, webSocket: client });
  }

  get(path) {
    let n = this.tree;
    for (const k of parts(path)) {
      if (n === null || typeof n !== "object" || !Object.hasOwn(n, k)) return null;
      n = n[k];
    }
    return n;
  }

  put(path, val) {
    const k = parts(path);
    if (!k.length || k.some((x) => BAD.includes(x))) return;
    const chain = [this.tree];
    let n = this.tree;
    for (let i = 0; i < k.length - 1; i++) {
      if (!Object.hasOwn(n, k[i]) || n[k[i]] === null || typeof n[k[i]] !== "object") {
        if (val === null) return;
        n[k[i]] = {};
      }
      n = n[k[i]];
      chain.push(n);
    }
    if (val === null) {
      delete n[k[k.length - 1]];
      for (let i = k.length - 2; i >= 0 && !Object.keys(chain[i + 1]).length; i--) delete chain[i][k[i]];
    } else n[k[k.length - 1]] = val;
  }

  send(ws, msg) {
    try { ws.send(JSON.stringify(msg)); } catch (e) {}
  }

  // avisa quem está escutando o caminho que mudou
  notify(path) {
    for (const [ws, c] of this.clients) {
      for (const sub of c.subs.values()) {
        if (!related(sub.path, path)) continue;
        if (sub.ev === "value") this.send(ws, { t: "v", path: sub.path, val: this.get(sub.path) });
        else this.children(ws, sub);
      }
    }
  }

  children(ws, sub) {
    const node = this.get(sub.path);
    const keys = node && typeof node === "object" ? Object.keys(node) : [];
    for (const key of sub.seen) if (!keys.includes(key)) sub.seen.delete(key);
    for (const key of keys) {
      if (sub.seen.has(key)) continue;
      sub.seen.add(key);
      this.send(ws, { t: "c", path: sub.path, key, val: node[key] });
    }
  }

  onMessage(ws, data) {
    const c = this.clients.get(ws);
    if (!c || typeof data !== "string" || data.length > 32000) return;
    let m;
    try { m = JSON.parse(data); } catch (e) { return; }
    if (!m || typeof m !== "object") return;
    const path = parts(m.path).join("/");
    if (!path) return;
    if (m.op === "sub") {
      if (c.subs.size >= 64) return;
      const sub = { path, ev: m.ev, seen: new Set() };
      c.subs.set(m.ev + " " + path, sub);
      if (m.ev === "value") this.send(ws, { t: "v", path, val: this.get(path) });
      else this.children(ws, sub);
    } else if (m.op === "unsub") {
      c.subs.delete("value " + path);
      c.subs.delete("child_added " + path);
    } else if (m.op === "set") {
      this.put(path, m.val ?? null);
      this.notify(path);
    } else if (m.op === "upd" && m.val && typeof m.val === "object") {
      for (const k of Object.keys(m.val)) this.put(path + "/" + k, m.val[k]);
      this.notify(path);
    } else if (m.op === "od") {
      if (c.od.size < 32) c.od.add(path);
    } else if (m.op === "odc") {
      c.od.delete(path);
    }
  }

  onClose(ws) {
    const c = this.clients.get(ws);
    if (!c) return;
    this.clients.delete(ws);
    for (const path of c.od) {
      this.put(path, null);
      this.notify(path);
    }
    try { ws.close(); } catch (e) {}
    if (!this.clients.size) this.tree = {};
  }
}
