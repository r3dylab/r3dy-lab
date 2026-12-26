"use strict";
const BROKER = window.PROVA || ["wss://relay.primal.net/", "wss://nos.lol/", "wss://relay.nostr.net/", "wss://nostr.mom/", "wss://offchain.pub/", "wss://broker.hivemq.com:8884/mqtt", "wss://broker.emqx.io:8084/mqtt", "wss://test.mosquitto.org:8081/mqtt"];
const LEGGI = 3500, DURATA = 3e4;
const app = document.getElementById("app"), TE = new TextEncoder(), TD = new TextDecoder();
const esc = (s) => String(s).replace(/[&<>"']/g, (c) => "&#" + c.charCodeAt(0) + ";");
const FORME = ['<path d="M12 3 22 21H2z"/>', '<path d="M12 1 23 12 12 23 1 12z"/>', '<circle cx="12" cy="12" r="10.5"/>', '<path d="M2 2h20v20H2z"/>'].map((p) => `<svg class="s" viewBox="0 0 24 24" aria-hidden="true">${p}</svg>`);
const rid = () => [...crypto.getRandomValues(new Uint8Array(8))].map((b) => b.toString(16).padStart(2, "0")).join("");
const mem = { get(k) {
  try {
    return JSON.parse(localStorage.getItem(k));
  } catch {
    return null;
  }
}, set(k, v) {
  try {
    localStorage.setItem(k, JSON.stringify(v));
  } catch {
  }
} };
const chiave = location.hash.slice(1).replace(/^tv-/, "");
let K, stanza;
async function apri() {
  const raw = Uint8Array.from(atob(chiave.replace(/-/g, "+").replace(/_/g, "/")), (c) => c.charCodeAt(0));
  if (raw.length !== 16) throw 0;
  K = await crypto.subtle.importKey("raw", raw, "AES-GCM", false, ["encrypt", "decrypt"]);
  stanza = [...new Uint8Array(await crypto.subtle.digest("SHA-256", raw))].slice(0, 10).map((b) => b.toString(16).padStart(2, "0")).join("");
}
async function cifra(o, k = K) {
  const iv = crypto.getRandomValues(new Uint8Array(12)), c = new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv }, k, TE.encode(JSON.stringify(o))));
  const r = new Uint8Array(12 + c.length);
  r.set(iv);
  r.set(c, 12);
  return r;
}
const decifra = (b, k = K) => crypto.subtle.decrypt({ name: "AES-GCM", iv: b.slice(0, 12) }, k, b.slice(12));
class Rete {
  constructor(ascolta, su, st = stanza, k = K) {
    this.st = st;
    this.k = k;
    this.asc = [].concat(ascolta);
    this.su = su;
    this.visti = /* @__PURE__ */ new Set();
    this.batt = 0;
    this.linee = BROKER.map((u) => ({ u, mq: /mqtt$/.test(u), ok: false, att: 500 }));
    this.linee.forEach((l) => this.collega(l));
    setInterval(() => this.linee.forEach((l) => {
      if (!l.ok) return;
      if (Date.now() - l.ult > 45e3) l.ws.close();
      else if (l.mq) l.ws.send(new Uint8Array([192, 0]));
    }), 15e3);
    const sveglia = () => {
      if (!document.hidden) this.linee.forEach((l) => {
        if (!l.ok) {
          clearTimeout(l.t);
          l.att = 500;
          this.collega(l);
        }
      });
    };
    document.addEventListener("visibilitychange", sveglia);
    addEventListener("online", sveglia);
  }
  get viva() {
    return this.linee.some((l) => l.ok);
  }
  collega(l) {
    if (l.ws && l.ws.readyState < 2) return;
    let ws;
    const giu = () => {
      if (l.ws !== ws) return;
      l.ok = false;
      clearTimeout(l.t);
      l.t = setTimeout(() => this.collega(l), l.att);
      l.att = Math.min(l.att * 2, 15e3);
    };
    try {
      ws = l.mq ? new WebSocket(l.u, "mqtt") : new WebSocket(l.u);
    } catch (e) {
      l.err = e.name;
      return;
    }
    l.ws = ws;
    ws.binaryType = "arraybuffer";
    ws.onclose = (e) => {
      l.err = "codice " + e.code;
      giu();
    };
    ws.onerror = giu;
    setTimeout(() => {
      if (!l.ok && l.ws === ws) ws.close();
    }, 9e3);
    const pronta = () => {
      l.ok = true;
      l.att = 500;
      this.su(null);
    };
    if (!l.mq) {
      ws.onopen = () => ws.send(JSON.stringify(["REQ", "g", { kinds: [24242], "#x": this.asc.map((d) => this.st + "-" + d) }]));
      ws.onmessage = (e) => {
        l.ult = Date.now();
        let m;
        try {
          m = JSON.parse(e.data);
        } catch {
          return;
        }
        if (m[0] === "EOSE" && !l.ok) pronta();
        else if (m[0] === "EVENT") {
          if (!l.ok) return;
          try {
            this.arriva(db64(m[2].content));
          } catch {
          }
        } else if (m[0] === "CLOSED") {
          l.att = 15e3;
          ws.close();
        }
      };
      return;
    }
    let buf = new Uint8Array(0);
    const str = (s) => {
      const b = TE.encode(s);
      return [b.length >> 8, b.length & 255, ...b];
    };
    ws.onopen = () => ws.send(pacco(16, [...str("MQTT"), 4, 2, 0, 60, ...str("g" + rid())]));
    ws.onmessage = (e) => {
      l.ult = Date.now();
      const n = new Uint8Array(e.data), j = new Uint8Array(buf.length + n.length);
      j.set(buf);
      j.set(n, buf.length);
      buf = j;
      for (; ; ) {
        let len = 0, m = 1, i = 1, b;
        do {
          if (i >= buf.length) return;
          b = buf[i++];
          len += (b & 127) * m;
          m *= 128;
        } while (b & 128);
        if (buf.length < i + len) return;
        const t = buf[0] >> 4, d = buf.slice(i, i + len);
        buf = buf.slice(i + len);
        if (t === 2) {
          if (d[1]) {
            ws.close();
            return;
          }
          const f = [0, 1];
          this.asc.forEach((a) => f.push(...str(`gioco/${this.st}/${a}`), 0));
          ws.send(pacco(130, f));
        }
        if (t === 9) pronta();
        if (t === 3) {
          const tl = d[0] << 8 | d[1];
          this.arriva(d.slice(2 + tl));
        }
      }
    };
  }
  async arriva(p) {
    try {
      const m = JSON.parse(TD.decode(await decifra(p, this.k)));
      if (this.visti.has(m.m)) return;
      this.visti.add(m.m);
      if (this.visti.size > 800) this.visti = new Set([...this.visti].slice(-300));
      this.su(m);
    } catch {
    }
  }
  // battito: messaggio di sola conferma, sui relay lo mando più di rado per non intasarli
  async manda(dove, o, battito) {
    const p = await cifra({ ...o, m: rid() }, this.k), pr = !battito || Date.now() - this.batt > 4500;
    let ev;
    if (pr && battito) this.batt = Date.now();
    const t = TE.encode(`gioco/${this.st}/${dove}`), b = new Uint8Array(2 + t.length + p.length);
    b[0] = t.length >> 8;
    b[1] = t.length & 255;
    b.set(t, 2);
    b.set(p, 2 + t.length);
    const k = pacco(48, b);
    this.linee.forEach((l) => {
      if (!l.ok || l.ws.readyState !== 1) return;
      if (l.mq) l.ws.send(k);
      else if (pr) l.ws.send(ev = ev || JSON.stringify(["EVENT", firma(24242, [["x", this.st + "-" + dove]], b64(p))]));
    });
  }
}
function pacco(t, c) {
  const L = [];
  let n = c.length;
  do {
    let b = n % 128;
    n = n >> 7;
    if (n) b |= 128;
    L.push(b);
  } while (n);
  const r = new Uint8Array(1 + L.length + c.length);
  r[0] = t;
  r.set(L, 1);
  r.set(c, 1 + L.length);
  return r;
}
const EC = { name: "ECDH", namedCurve: "P-256" }, b64 = (b) => btoa(String.fromCharCode(...new Uint8Array(b))), db64 = (s) => Uint8Array.from(atob(s), (c) => c.charCodeAt(0));
async function canale(cod) {
  const h = new Uint8Array(await crypto.subtle.digest("SHA-256", TE.encode("tv" + cod)));
  return ["tv" + cod, await crypto.subtle.importKey("raw", h.slice(0, 16), "AES-GCM", false, ["encrypt", "decrypt"])];
}
async function coppia() {
  const c = await crypto.subtle.generateKey(EC, false, ["deriveKey"]);
  return { pub: b64(await crypto.subtle.exportKey("raw", c.publicKey)), con: async (p) => crypto.subtle.deriveKey({ name: "ECDH", public: await crypto.subtle.importKey("raw", db64(p), EC, false, []) }, c.privateKey, { name: "AES-GCM", length: 128 }, false, ["encrypt", "decrypt"]) };
}
async function tvNuova() {
  const cod = String(1e3 + crypto.getRandomValues(new Uint16Array(1))[0] % 9e3), c = await coppia(), [st, k] = await canale(cod);
  document.body.className = "tv";
  schermo("cod", `<div class="mid"><p style="font-size:4vmin">Sul telefono apri il link del gioco, tocca <b>Accendi la TV</b> e scrivi</p><div style="font-size:34vmin;font-weight:700;line-height:1;letter-spacing:.06em">${cod}</div><p id="st" style="font-size:3vmin">Mi collego…</p></div>`);
  const R = new Rete("a", async (m) => {
    if (!m || !m.pub) return;
    try {
      const x = JSON.parse(TD.decode(await decifra(db64(m.c), await c.con(m.pub))));
      if (/^[\w-]{22}$/.test(x.k)) {
        location.hash = "tv-" + x.k;
      }
    } catch {
    }
  }, st, k);
  const t0 = Date.now();
  setInterval(() => {
    R.manda("b", { pub: c.pub });
    const e = document.getElementById("st");
    if (e) e.textContent = R.viva ? "Collegata, aspetto il telefono" : Date.now() - t0 < 12e3 ? "Mi collego…" : "Non riesco a collegarmi: " + R.linee.map((l) => l.u.split("/")[2].split(":")[0] + " " + (l.err || "muto").replace("codice ", "")).join(", ") + " · ore " + (/* @__PURE__ */ new Date()).toLocaleString("it-IT");
  }, 1200);
}
async function accendi(cod) {
  const c = await coppia(), [st, k] = await canale(cod);
  let fatto = 0;
  const R = new Rete("b", async (m) => {
    if (!m || !m.pub || fatto) return;
    fatto = 1;
    const t = b64(await cifra({ k: chiave }, await c.con(m.pub)));
    for (let i = 0; i < 3; i++) {
      R.manda("a", { pub: c.pub, c: t });
      await new Promise((r) => setTimeout(r, 400));
    }
  }, st, k);
}
async function sveglio() {
  const f = async () => {
    var _a;
    try {
      await ((_a = navigator.wakeLock) == null ? void 0 : _a.request("screen"));
    } catch {
    }
  };
  f();
  document.addEventListener("visibilitychange", () => document.hidden || f());
}
function schermo(id, html) {
  if (app.dataset.v === id) return false;
  app.dataset.v = id;
  app.innerHTML = html;
  return true;
}
function telefono() {
  let io = mem.get("io-" + stanza) || { id: rid(), nome: "" }, S = null, ult = 0, mio = null, t0 = 0, altro = false, conf = null, chiesto = null, acc = 0, menu = false;
  const salva = () => mem.set("io-" + stanza, io);
  salva();
  const R = new Rete("t", (m) => {
    if (!m) {
      saluta();
      return;
    }
    if (S && (m.avvio === S.avvio ? m.s < S.s : m.su > S.su + Date.now() - ult)) return;
    if (S && (S.avvio !== m.avvio || S.gg !== m.gg)) mio = null;
    S = m;
    ult = Date.now();
    if (chiesto && S.g.some((p) => p.id === io.id)) chiesto = null;
    disegna();
  });
  const manda = (o, b) => R.manda("p", { id: io.id, nome: io.nome, ...o }, b);
  const saluta = (b) => manda({ k: "ciao" }, b);
  setInterval(() => {
    saluta(true);
    if (mio && S && S.n === mio.n && S.f === "apri" && !S.r.includes(io.id)) manda({ k: "r", n: mio.n, a: mio.a, ms: mio.ms });
    stato();
  }, 2500);
  function stato() {
    if (S && R.viva && Date.now() - ult > 13e3) {
      S = null;
      chiesto = null;
      acc = 0;
      disegna();
    }
    const giu = !R.viva || S && Date.now() - ult > 9e3;
    let e = document.querySelector(".off");
    if (giu && !e) {
      e = document.createElement("div");
      e.className = "off";
      e.textContent = "Mi sto ricollegando…";
      document.body.append(e);
    }
    if (!giu && e) e.remove();
  }
  function entra(n) {
    io.nome = n.trim().slice(0, 14);
    if (!io.nome) return;
    salva();
    chiesto = 1;
    altro = false;
    conf = null;
    manda({ k: "entra" });
    sveglio();
    app.dataset.v = "";
    disegna();
  }
  app.addEventListener("click", (e) => {
    var _a;
    const b = e.target.closest("button");
    if (!b) return;
    const d = b.dataset;
    if (d.acc) {
      acc = 1;
      app.dataset.v = "";
      disegna();
      app.querySelector("input").focus();
    } else if (d.noacc) {
      acc = 0;
      disegna();
    } else if (d.tv) {
      location.hash = "tv-" + chiave;
      location.reload();
    } else if (d.n != null) {
      if (d.preso) conf = d.n, app.dataset.v = "", disegna();
      else entra(d.n);
    } else if (d.si) entra(conf);
    else if (d.no) {
      conf = null;
      altro = false;
      app.dataset.v = "";
      disegna();
    } else if (d.altro) {
      altro = true;
      app.dataset.v = "";
      disegna();
      app.querySelector("input").focus();
    } else if (d.cambia) {
      io.nome = "";
      salva();
      manda({ k: "esce" });
      app.dataset.v = "";
      disegna();
    } else if (d.a != null && (S == null ? void 0 : S.f) === "apri" && (mio == null ? void 0 : mio.n) !== S.n) {
      mio = { n: S.n, a: +d.a, ms: Date.now() - t0 };
      (_a = navigator.vibrate) == null ? void 0 : _a.call(navigator, 30);
      manda({ k: "r", ...mio });
      disegna();
    } else if (d.menu != null) {
      menu = d.menu === "1";
      app.dataset.v = "";
      disegna();
    } else if (d.k) {
      menu = false;
      manda({ k: d.k, v: S.v });
      app.dataset.v = "";
      disegna();
    } else if (d.av) {
      b.disabled = true;
      setTimeout(() => b.disabled = false, 900);
      manda({ k: "avanti", v: S.v });
    }
  });
  app.addEventListener("submit", (e) => {
    e.preventDefault();
    if (!S && acc) {
      const c = app.querySelector("input").value.trim();
      if (/^\d{4}$/.test(c)) {
        acc = 2;
        accendi(c);
        disegna();
      }
      return;
    }
    entra(app.querySelector("input").value);
  });
  function disegna() {
    document.body.className = "";
    if (!S && acc) return schermo("acc" + acc, acc === 2 ? `<div class="mid"><h1>Accendo la TV…</h1><p>Se non parte in dieci secondi, ricontrolla il numero.</p><button data-acc="1">Riscrivi il numero</button></div>` : `<div class="mid"><h1>Che numero c’è sulla TV?</h1><p>Sul browser della TV apri<br><b>${esc((location.host + location.pathname).replace(/\/$/, ""))}</b></p><form class="riga"><input inputmode="numeric" maxlength="4" autocomplete="off" aria-label="Numero sulla TV"><button>Vai</button></form><button class="link" data-noacc="1">Indietro</button></div>`);
    if (!S) return schermo("att", '<div class="mid"><h1>Ci siamo quasi</h1><p>La TV non è ancora accesa. Se deve accenderla qualcun altro, resta qui.</p></div><button class="avanti" data-acc="1">Accendi la TV</button><button class="link" data-tv="1">Usa questo schermo come TV</button>');
    const me = S.g.find((p) => p.id === io.id);
    if (!me) {
      if (chiesto && io.nome) return schermo("entro", '<div class="mid"><h1>Entro…</h1></div>');
      if (conf) return schermo("conf", `<div class="mid"><h1>${esc(conf)} sta già giocando</h1><p>Sei tu e ti si era chiuso il gioco?</p><button data-si="1">Sì, sono io</button><button class="link" data-no="1">No, torna indietro</button></div>`);
      if (altro) return schermo("altro", '<div class="mid"><h1>Come ti chiami?</h1><form class="riga"><input maxlength="14" autocomplete="off" aria-label="Il tuo nome"><button>Entra</button></form><button class="link" data-no="1">Torna ai nomi</button></div>');
      const presi = S.g.map((p) => p.nome);
      return schermo("nomi" + presi, `<h1>Chi sei?</h1><div class="nomi">${S.nomi.map((n) => {
        const p = presi.includes(n);
        return `<button data-n="${esc(n)}"${p ? ' class="preso" data-preso="1"' : ""}>${esc(n)}${p ? " ✓" : ""}</button>`;
      }).join("")}<button class="altro" data-altro="1">Un altro nome</button></div>`);
    }
    const boss = S.boss === io.id, av = (t) => boss ? `<button class="avanti" data-av="1">${t}</button>` : "", pie = `<div class="pie"><span>${esc(me.nome)}</span>${boss ? '<button class="link" data-menu="1">Termina</button>' : ""}<span>${me.p} punti</span></div>`, k = S.f + S.n + S.v + boss;
    if (!boss || S.f === "sala" || S.f === "fine") menu = false;
    if (menu) return schermo("menu", `<div class="mid"><h1>Che facciamo?</h1><button class="avanti" data-menu="0">Continua a giocare</button><button class="avanti chiaro" data-k="podio">Finisci qui e mostra il podio</button><button class="avanti chiaro" data-k="azzera">Ricomincia da capo</button><p>Da capo: stessi giocatori, punti a zero.</p></div>`);
    if (S.f === "sala") return schermo("sala" + boss + me.nome, `<div class="mid"><h1>Ciao ${esc(me.nome)}</h1><p>Sei dentro. Guarda la TV.</p><button class="link" data-cambia="1">Non sono ${esc(me.nome)}</button></div>${boss ? '<p style="text-align:center">Quando ci siete tutti, parti tu:</p>' : ""}${av("Inizia il gioco")}`);
    if (S.f === "leggi") return schermo(k, `<div class="mid"><p>Domanda ${S.n + 1}</p><h1>${esc(S.q)}</h1><p>Guarda la TV</p></div>${pie}`);
    if (S.f === "apri") {
      if (S.r.includes(io.id) || (mio == null ? void 0 : mio.n) === S.n) return schermo("dato" + S.n, `<div class="mid"><h1>${(mio == null ? void 0 : mio.n) === S.n ? esc(S.a[mio.a]) : "Fatto"}</h1><p>Risposta mandata. Vediamo gli altri.</p></div>${pie}`);
      if (schermo("apri" + S.n, `<p class="dom">${esc(S.q)}</p><div class="risp">${S.a.map((a, i) => `<button class="c${i}" data-a="${i}">${FORME[i]}${esc(a)}</button>`).join("")}</div>${pie}`)) t0 = Date.now() - Math.max(0, DURATA - S.resta);
      return;
    }
    if (S.f === "svela") {
      const e = me.e;
      document.body.className = e === 1 ? "ok" : e === 0 ? "no" : "";
      const T = S.voto ? e === 1 ? "Come la maggioranza" : e === 0 ? "Voto solitario" : "Non hai votato" : e === 1 ? "Giusta!" : e === 0 ? "Sbagliata" : "Tempo scaduto";
      return schermo(k, `<div class="mid"><h1>${T}</h1><div class="big">+${me.d}</div><p>Sei ${me.pos}° su ${S.g.length}</p></div>${av("Avanti")}${pie}`);
    }
    if (S.f === "classifica") return schermo(k, `<div class="mid"><p>Per ora sei</p><div class="big">${me.pos}°</div><p>${me.p} punti</p></div>${av("Prossima domanda")}${pie}`);
    if (S.f === "fine") {
      document.body.className = me.pos === 1 ? "ok" : "";
      return schermo(k, `<div class="mid"><p>${me.pos === 1 ? "Hai vinto tu" : "Finito"}</p><div class="big">${me.pos}°</div><h1>${esc(me.nome)}</h1><p>${me.p} punti</p></div>${boss ? '<button class="avanti" data-k="azzera">Gioca di nuovo</button>' : ""}`);
    }
  }
  disegna();
}
async function tv() {
  document.body.className = "tv";
  const mk = "tv-" + stanza;
  let D, foto = {};
  try {
    D = JSON.parse(TD.decode(await decifra(new Uint8Array(await (await fetch("dati.bin")).arrayBuffer()))));
  } catch {
    return schermo("err", '<div class="mid"><h1>Non riesco ad aprire le domande</h1><p>Controlla che il link sia completo e ricarica.</p></div>');
  }
  const N = D.d.length;
  const nuovo = () => ({ f: "sala", n: -1, v: 0, g: [], r: {}, boss: null, gg: rid() });
  let G = mem.get(mk);
  if (!G || Date.now() - (G.quando || 0) > 6 * 36e5) G = nuovo();
  if (G.f === "leggi" || G.f === "apri") {
    G.f = "classifica";
    G.n--;
    if (G.n < 0) G.f = "sala";
    G.r = {};
  }
  const avvio = Date.now() + Math.random(), visto = {};
  let fine = 0, tm, morta = false;
  const salva = () => {
    G.quando = Date.now();
    mem.set(mk, G);
  };
  const R = new Rete(["p", "t"], (m) => {
    if (!m) return manda();
    if (!m.avvio) return riceve(m);
    if (m.avvio !== avvio && m.su < Date.now() - avvio && !morta) {
      morta = true;
      clearTimeout(tm);
      schermo("morta", '<div class="mid"><h1>Il gioco è aperto su un altro schermo</h1><button onclick="location.reload()">Riportalo qui</button></div>');
    }
  });
  const ordine = () => [...G.g].sort((a, b) => b.p - a.p);
  const pos = (p) => 1 + G.g.filter((x) => x.p > p.p).length;
  const vivo = (p) => Date.now() - (visto[p.id] || 0) < 17e3;
  let sq = 0;
  function manda(batt) {
    if (morta) return;
    const q = D.d[G.n], c = G.f !== "sala" && G.f !== "fine" && q;
    R.manda("t", { avvio, su: Date.now() - avvio, s: ++sq, f: G.f, n: G.n, v: G.v, gg: G.gg, boss: G.boss, nomi: D.nomi, q: c ? q.q : "", a: c && G.f !== "leggi" ? q.a : [], voto: !!(q && q.voto), resta: Math.max(0, fine - Date.now()), r: Object.keys(G.r), g: G.g.map((p) => {
      var _a;
      return { id: p.id, nome: p.nome, p: p.p, d: p.d || 0, e: (_a = p.e) != null ? _a : -1, pos: pos(p) };
    }) }, batt === true);
  }
  setInterval(() => {
    manda(true);
    if (G.f === "sala") disegna();
    if (G.f === "apri") tuttiFatto();
    if (G.f === "sala" || G.f === "svela" || G.f === "classifica") {
      const b = G.g.find((p) => p.id === G.boss);
      if ((!b || !vivo(b)) && Date.now() - avvio > 18e3) {
        const x = G.g.find(vivo);
        if (x) G.boss = x.id;
      }
    }
  }, 1500);
  function riceve(m) {
    var _a;
    if (morta) return;
    visto[m.id] = Date.now();
    let p = G.g.find((x) => x.id === m.id);
    if (m.k === "entra" || m.k === "ciao" && m.nome && !p && !G.g.some((x) => x.nome === m.nome)) {
      const nome = String(m.nome).slice(0, 14);
      if (!nome) return;
      const v = G.g.find((x) => x.nome === nome);
      if (v && v.id !== m.id) {
        if (p) G.g = G.g.filter((x) => x !== p);
        if (G.r[v.id]) {
          G.r[m.id] = G.r[v.id];
          delete G.r[v.id];
        }
        if (G.boss === v.id) G.boss = m.id;
        v.id = m.id;
      } else if (p) p.nome = nome;
      else {
        if (G.g.length >= 30) return;
        G.g.push({ id: m.id, nome, p: 0 });
        suono(660, 0.08);
      }
      G.boss = G.boss || m.id;
      if (nome === D.capo && G.f === "sala" && !p) G.boss = m.id;
      salva();
      manda();
      if (G.f === "sala") disegna();
    } else if (m.k === "esce" && p && G.f === "sala") {
      G.g = G.g.filter((x) => x !== p);
      if (G.boss === p.id) G.boss = ((_a = G.g[0]) == null ? void 0 : _a.id) || null;
      salva();
      manda();
      disegna();
    } else if (m.k === "r" && p && G.f === "apri" && m.n === G.n && !G.r[m.id] && m.a >= 0 && m.a < 4) {
      G.r[m.id] = { a: m.a | 0, ms: Math.min(DURATA, Math.max(0, +m.ms || 0)) };
      suono(520 + Object.keys(G.r).length * 40, 0.05);
      manda();
      conta();
      tuttiFatto();
    } else if ((m.k === "azzera" || m.k === "podio") && m.id === G.boss && m.v === G.v) m.k === "azzera" ? azzera() : podio();
    else if (m.k === "avanti" && m.id === G.boss && m.v === G.v) avanti();
  }
  function tuttiFatto() {
    const at = G.g.filter((p) => vivo(p) || G.r[p.id]);
    if (at.length && at.every((p) => G.r[p.id])) {
      clearTimeout(tm);
      tm = setTimeout(svela, 700);
    }
  }
  function vai(f) {
    G.f = f;
    G.v++;
    salva();
    manda();
    disegna();
  }
  function domanda() {
    G.n++;
    if (G.n >= N) {
      vai("fine");
      fanfara();
      return;
    }
    G.r = {};
    G.g.forEach((p) => {
      p.d = 0;
      p.e = -1;
    });
    vai("leggi");
    clearTimeout(tm);
    tm = setTimeout(() => {
      fine = Date.now() + DURATA;
      vai("apri");
      tm = setTimeout(svela, DURATA + 900);
    }, LEGGI);
  }
  function svela() {
    clearTimeout(tm);
    if (G.f !== "apri") return;
    const q = D.d[G.n];
    let giuste = q.ok;
    if (q.voto) {
      const c = [0, 0, 0, 0];
      Object.values(G.r).forEach((r) => c[r.a]++);
      const mx = Math.max(...c);
      giuste = mx ? [0, 1, 2, 3].filter((i) => c[i] === mx) : [];
    }
    G.giuste = giuste;
    G.g.forEach((p) => {
      const r = G.r[p.id];
      p.e = r ? +giuste.includes(r.a) : -1;
      p.d = p.e === 1 ? q.voto ? 500 : Math.round(1e3 - 500 * r.ms / DURATA) : 0;
      p.p += p.d;
    });
    vai("svela");
    suono(523, 0.12);
    suono(784, 0.25, 0.12);
  }
  function podio() {
    if (G.f === "sala" || G.f === "fine") return;
    clearTimeout(tm);
    if (G.f === "leggi" || G.f === "apri") G.r = {};
    vai("fine");
    fanfara();
  }
  function azzera() {
    clearTimeout(tm);
    const g = G.g.filter((p) => vivo(p) || p.id === G.boss).map((p) => ({ id: p.id, nome: p.nome, p: 0 })), bo = G.boss, v = G.v;
    G = nuovo();
    G.g = g;
    G.boss = bo;
    G.v = v;
    const c = document.getElementById("cor");
    if (c) c.remove();
    vai("sala");
  }
  function avanti() {
    if (G.f === "sala") {
      if (G.g.length) domanda();
    } else if (G.f === "leggi" || G.f === "apri") {
      if (G.f === "apri") svela();
    } else if (G.f === "svela") {
      if (G.n + 1 >= N) {
        vai("fine");
        fanfara();
      } else if ((G.n + 1) % 3 === 0) vai("classifica");
      else domanda();
    } else if (G.f === "classifica") domanda();
  }
  addEventListener("keydown", (e) => {
    var _a, _b;
    if ([" ", "Enter", "ArrowRight", "PageDown"].includes(e.key) && !morta) {
      e.preventDefault();
      avanti();
    }
    if (e.key === "f") (_b = (_a = document.documentElement).requestFullscreen) == null ? void 0 : _b.call(_a);
  });
  app.addEventListener("click", (e) => {
    var _a, _b;
    const b = e.target.closest("button");
    if (!b) return;
    audio();
    const d = b.dataset;
    b.blur();
    if (d.av) avanti();
    if (d.fs) (_b = (_a = document.documentElement).requestFullscreen) == null ? void 0 : _b.call(_a).catch(() => {
    });
    if (d.boss) {
      G.boss = d.boss;
      salva();
      manda();
      disegna();
    }
    if (d.due) {
      if (d.due === "1") {
        const t = b.textContent;
        b.dataset.due = "2";
        b.textContent = "Sicuro? Tocca ancora";
        setTimeout(() => {
          if (b.isConnected) {
            b.dataset.due = "1";
            b.textContent = t;
          }
        }, 3e3);
      } else if (d.cosa === "podio") podio();
      else azzera();
    }
  });
  let ac;
  const audio = () => {
    try {
      ac = ac || new (window.AudioContext || webkitAudioContext)();
      ac.resume();
    } catch {
    }
  };
  function suono(f, d, dopo = 0) {
    if (!ac || ac.state !== "running") return;
    const o = ac.createOscillator(), g = ac.createGain(), t = ac.currentTime + dopo;
    o.type = "triangle";
    o.frequency.value = f;
    g.gain.setValueAtTime(0.18, t);
    g.gain.exponentialRampToValueAtTime(1e-3, t + d);
    o.connect(g).connect(ac.destination);
    o.start(t);
    o.stop(t + d);
  }
  function fanfara() {
    [523, 659, 784, 1047, 784, 1047].forEach((f, i) => suono(f, 0.3, i * 0.16));
    coriandoli();
  }
  function coriandoli() {
    if (matchMedia("(prefers-reduced-motion:reduce)").matches) return;
    const c = document.createElement("canvas");
    c.id = "cor";
    document.body.append(c);
    const w = c.width = innerWidth, h = c.height = innerHeight, x = c.getContext("2d"), col = ["#d42a3c", "#1766b8", "#ffc845", "#1d8a48", "#fff6e6"];
    const P = Array.from({ length: 140 }, (_, i) => ({ x: Math.random() * w, y: -Math.random() * h, v: h * (25e-4 + Math.random() * 3e-3), r: Math.random() * 6, c: col[i % 5], s: h * 0.012 }));
    let t = 0;
    (function f() {
      if (!c.isConnected) return;
      x.clearRect(0, 0, w, h);
      for (const p of P) {
        p.y += p.v;
        p.r += 0.08;
        if (p.y > h && t < 700) p.y = -20;
        x.fillStyle = p.c;
        x.save();
        x.translate(p.x + Math.sin(p.r) * 12, p.y);
        x.rotate(p.r);
        x.fillRect(-p.s / 2, -p.s / 3, p.s, p.s * 0.6);
        x.restore();
      }
      if (++t < 1100) requestAnimationFrame(f);
      else c.remove();
    })();
  }
  const url = location.origin + location.pathname + "#" + chiave;
  let qr = "";
  await new Promise((r) => {
    const s = document.createElement("script");
    s.src = "qrcode.js";
    s.onload = () => {
      const q = qrcode(0, "M");
      q.addData(url);
      q.make();
      qr = q.createSvgTag({ cellSize: 4, margin: 0, scalable: true });
      r();
    };
    s.onerror = r;
    document.head.append(s);
  });
  const nomiDi = (i) => G.g.filter((p) => {
    var _a;
    return ((_a = G.r[p.id]) == null ? void 0 : _a.a) === i;
  }).map((p) => p.nome).join(", ");
  const conta = () => {
    const e = document.getElementById("cn");
    if (e) e.textContent = Object.keys(G.r).length + " su " + G.g.length;
  };
  const barra = (t, b) => `<div class="giu-tv"><span>${t}</span><span><button class="poco" data-due="1" data-cosa="podio">Termina</button>${b ? ` <button data-av="1">${b}</button>` : ""}</span></div>`;
  function disegna() {
    if (morta) return;
    const q = D.d[G.n];
    if (G.f === "sala") {
      const pr = Object.keys(foto).length, tot = D.d.filter((x) => x.f).length;
      return schermo("sala" + JSON.stringify(G.g.map((p) => [p.nome, vivo(p), p.id === G.boss])) + (pr === tot) + R.viva, `<div class="lob"><div class="qr">${qr}</div><div><h1>${esc(D.titolo)}</h1><p>Inquadra il codice col telefono, o apri il link nel gruppo.</p><div class="chi">${G.g.map((p) => `<button data-boss="${esc(p.id)}" class="${p.id === G.boss ? "boss" : ""}${vivo(p) ? "" : " via"}">${esc(p.nome)}</button>`).join("") || '<span style="font-size:3.4vmin;opacity:.7">Aspetto il primo…</span>'}</div>${G.g.length ? '<p style="font-size:2.6vmin;margin:1vmin 0">In giallo chi comanda dal telefono. Tocca un altro nome per cambiare.</p>' : ""}</div></div><div class="giu-tv"><span>${!R.viva ? "Mi collego…" : pr < tot ? `Carico le foto` : `${N} domande pronte`}</span><span><button data-fs="1" style="background:none;color:#fff6e6">Schermo intero</button>${G.g.length ? ' <button data-av="1">Inizia</button>' : ""}</span></div>`);
    }
    const testa = (n) => `<div class="top"><i>${G.n + 1}<small>di ${N}</small></i><b>${esc(q.q)}</b><i id="sec">${n}</i></div>`;
    if (G.f === "leggi" || G.f === "apri" || G.f === "svela") {
      const sv = G.f === "svela", c = [0, 1, 2, 3].map((i) => Object.values(G.r).filter((r) => r.a === i).length);
      const ris = G.f === "leggi" ? "" : `<div class="gr${q.voto ? " voto" : ""}">${q.a.map((a, i) => `<div class="c${i}${sv ? G.giuste.includes(i) ? " su" : " giu" : ""}">${FORME[i]}<span>${esc(a)}${sv && c[i] ? `<small class="chi-ha">${esc(nomiDi(i))}</small>` : ""}</span>${sv ? `<em>${c[i]}</em>` : ""}</div>`).join("")}</div>`;
      const im = q.f && foto[q.f] ? `<div class="foto"><img class="dietro" src="${foto[q.f]}" alt=""><img src="${foto[q.f]}" alt=""></div>` : G.f === "leggi" ? '<div class="mid"><h1>Si vota</h1><p style="font-size:4vmin">500 punti a chi sta con la maggioranza</p></div>' : "";
      schermo(G.f + G.n + G.v, testa(G.f === "apri" ? 30 : "") + im + (G.f === "apri" ? '<div class="barra"><div></div></div>' : "") + ris + barra(G.f === "leggi" ? "Leggete bene…" : G.f === "apri" ? `Hanno risposto <b id="cn">${Object.keys(G.r).length} su ${G.g.length}</b>` : "", sv ? "Avanti" : G.f === "apri" ? "Chiudi" : ""));
      if (G.f === "apri") {
        const b = app.querySelector(".barra div"), s = document.getElementById("sec");
        let u = -1;
        (function g() {
          if (!b.isConnected) return;
          const r = Math.max(0, fine - Date.now());
          b.style.transform = `scaleX(${r / DURATA})`;
          const x = Math.ceil(r / 1e3);
          if (x !== u) {
            u = x;
            s.textContent = x;
            if (x <= 5 && x > 0) suono(880, 0.06);
          }
          requestAnimationFrame(g);
        })();
      }
      return;
    }
    if (G.f === "classifica") return schermo("cl" + G.v, `<h1 style="text-align:center">Classifica</h1><div class="cl">${ordine().slice(0, 10).map((p) => `<div><span>${pos(p)}</span><span>${esc(p.nome)}</span><small>${p.d ? "+" + p.d : ""}</small><span>${p.p}</span></div>`).join("")}</div>${barra(`Mancano ${N - G.n - 1} domande`, "Prossima domanda")}`);
    if (G.f === "fine") {
      const o = ordine(), t = [[o[1], 52, "c1", 0.5], [o[0], 72, "c0", 1.2], [o[2], 40, "c3", 0]].filter((x) => x[0]);
      return schermo("fine" + G.v, `<h1 style="text-align:center">${esc(D.fine)}</h1><div class="pod">${t.map(([p, h, c, r]) => `<div class="${c}" style="height:${h * 0.82}vmin;animation-delay:${r}s"><span class="big">${pos(p)}</span>${esc(p.nome)}<small>${p.p}</small></div>`).join("")}</div><div class="giu-tv"><span>${o.slice(3).map((p) => `${pos(p)}. ${esc(p.nome)} ${p.p}`).join("&ensp; ")}</span><button data-due="1" data-cosa="azzera">Gioca di nuovo</button></div>`);
    }
  }
  sveglio();
  disegna();
  for (const q of D.d) if (q.f) for (let i = 0; i < 4; i++) try {
    const b = await decifra(new Uint8Array(await (await fetch("f/" + q.f + ".bin")).arrayBuffer()));
    foto[q.f] = URL.createObjectURL(new Blob([b], { type: "image/jpeg" }));
    break;
  } catch {
    await new Promise((r) => setTimeout(r, 800));
  }
  disegna();
}
apri().then(() => location.hash.startsWith("#tv-") ? tv() : telefono(), () => chiave === "" ? tvNuova() : schermo("no", '<div class="mid"><h1>Link incompleto</h1><p>Riapri quello mandato nel gruppo, intero.</p></div>'));
addEventListener("hashchange", () => location.reload());
