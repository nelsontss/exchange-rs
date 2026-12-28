"use strict";
const systems = {
  tunnel: [
    "Cloudflare",
    "Ingress",
    "The public demo uses a Quick Tunnel to reach Nginx over HTTPS. Local browsers connect directly.",
    "deployment",
  ],
  "exchange-ui": [
    "Exchange UI",
    "React · Nginx",
    "Nginx serves the trading UI and proxies REST and WebSocket traffic. Measurements cover the proxy, not the visitor’s browser.",
    "local-dev",
  ],
  identity: [
    "Identity",
    "Authentication",
    "Issues signed tokens for users and bots. The order service and private market data service verify them using cached public keys.",
    "components/identity",
    "Requests/s",
  ],
  postgres: [
    "PostgreSQL",
    "Database",
    "Stores identity data, order history, public trades and one-minute candles. Matching runs independently of this database.",
    "system-design",
  ],
  "market-simulator": [
    "Simulator",
    "Market makers",
    "Bots use the same order API as traders. The rate counts submit and cancellation attempts, including retries.",
    "components/market-simulator",
    "Attempts/s",
  ],
  "order-gateway": [
    "Order service",
    "Order entry",
    "Checks scopes, prices and sizes before forwarding orders and cancellations. HTTP counts exclude health probes.",
    "components/order-gateway",
    "Requests/s",
  ],
  "engine-pod": [
    "Engine pod",
    "Matching",
    "One writer per symbol persists commands before matching. The rate counts applied live commands, including business rejections.",
    "components/engine-pod",
    "Commands/s",
  ],
  wal: [
    "WAL",
    "Durability",
    "The engine syncs its segmented write-ahead log before applying a command. Its resource usage is included in the engine pod.",
    "components/engine-pod",
  ],
  "private-market-data": [
    "Private market data",
    "Private REST · WS",
    "Consumes private reports and routes them to authenticated participants. Counts incoming reports before deduplication.",
    "components/private-market-data",
    "Reports/s",
  ],
  "market-data": [
    "Public market data",
    "Public REST · WS",
    "Builds public books and streams trades and level changes. Counts incoming live events before deduplication.",
    "components/market-data",
    "Events/s",
  ],
  kafka: [
    "Kafka",
    "Event log",
    "Carries WAL commands, public market events and private execution reports. Publishing runs outside the order acknowledgement path.",
    "components/communication",
  ],
  s3: [
    "Checkpoints",
    "Recovery",
    "Versioned snapshots let an engine restart from a known sequence and replay the tail. Local S3 uses LocalStack. The AWS demo stores snapshots on the engine volume.",
    "components/engine-pod",
  ],
};
// Request arrows point to the callee. Streams follow the payload, even
// when the consumer opens the connection (WebSockets and Kafka).
const links = [
  ["tunnel", "exchange-ui", "Proxy HTTPS"],
  ["exchange-ui", "identity", "Login & OAuth"],
  ["identity", "postgres", "Account queries"],
  ["exchange-ui", "order-gateway", "Submit & cancel"],
  ["market-simulator", "order-gateway", "Submit & cancel"],
  ["market-simulator", "identity", "OAuth token"],
  ["order-gateway", "identity", "GET JWKS"],
  ["private-market-data", "identity", "GET JWKS"],
  ["order-gateway", "engine-pod", "Order RPC"],
  ["engine-pod", "wal", "Append & sync"],
  ["engine-pod", "s3", "Load checkpoint"],
  ["engine-pod", "s3", "Background snapshots", "stream"],
  ["engine-pod", "kafka", "Events & WAL", "stream"],
  ["kafka", "engine-pod", "Recovery replay", "stream"],
  ["kafka", "market-data", "Market events", "stream"],
  ["kafka", "private-market-data", "Reports", "stream"],
  ["market-data", "engine-pod", "GetBookSnapshot"],
  ["market-data", "postgres", "Trade & candle SQL"],
  ["private-market-data", "postgres", "Order SQL"],
  ["exchange-ui", "market-data", "GET book & candles"],
  ["exchange-ui", "private-market-data", "GET orders"],
  ["market-data", "exchange-ui", "Live book & trades", "stream"],
  ["private-market-data", "exchange-ui", "Live reports", "stream"],
  ["private-market-data", "market-simulator", "Live reports", "stream"],
];
const map = document.querySelector("#map");
const wires = document.querySelector("#wires");
const nodes = new Map();
let selected;
let measurements = {};
const unpin = document.querySelector("#unpin");
unpin.onclick = () => {
  unpin.hidden = true;
};
document.addEventListener("keydown", (event) => {
  if (event.key === "Escape") unpin.hidden = true;
});
const layers = [
  ["Entry", ["tunnel", "exchange-ui", "market-simulator"]],
  ["APIs", ["private-market-data", "identity", "order-gateway", "market-data"]],
  ["Logic", ["wal", "engine-pod", "s3"]],
  ["Event bus", ["kafka"]],
  ["Storage", ["postgres"]],
];
const level = new Map();
layers.forEach(([name, ids], index) => {
  const band = document.createElement("div");
  band.className = "band";
  band.setAttribute("role", "group");
  band.setAttribute("aria-label", name);
  const heading = document.createElement("div");
  heading.className = "band-title";
  heading.textContent = name;
  const row = document.createElement("div");
  row.className = ids.length === 4 ? "tier apis" : "tier";
  band.append(heading, row);
  map.append(band);
  for (const id of ids) {
    level.set(id, index);
    const [title, kind] = systems[id];
    const node = document.createElement("button");
    node.type = "button";
    node.innerHTML = "<span></span><strong></strong><small></small>";
    node.querySelector("span").textContent = kind;
    node.querySelector("strong").textContent = title;
    node.setAttribute("aria-controls", "inspector");
    node.addEventListener("pointerenter", (e) => {
      if (unpin.hidden && e.pointerType === "mouse") selectNode(id);
    });
    node.addEventListener("focus", () => selectNode(id));
    node.addEventListener("click", () => {
      selectNode(id);
      unpin.hidden = false;
      if (matchMedia("(max-width: 1000px)").matches)
        document
          .querySelector("#inspector")
          .scrollIntoView({ block: "nearest" });
    });
    row.append(node);
    nodes.set(id, node);
  }
});

const edges = links.map(([from, to, label, kind = "request"]) => {
  const line = document.createElementNS("http://www.w3.org/2000/svg", "path");
  line.classList.add(kind);
  line.dataset.from = from;
  line.dataset.to = to;
  wires.append(line);
  return { from, to, label, line, kind };
});

// Space endpoints along each face in the same order as the neighboring nodes.
// Use the same tie-break at both ends of a request/stream pair.
function port(edge, id, other, size) {
  const direction = Math.sign(level.get(other) - level.get(id));
  const neighbors = layers[level.get(other)][1];
  const peers = edges.filter(
    ({ from, to }) =>
      (from === id || to === id) &&
      level.get(from === id ? to : from) === level.get(other),
  );
  const position = ({ from, to }) => neighbors.indexOf(from === id ? to : from);
  peers.sort((a, b) => position(a) - position(b));
  if (!direction) {
    const horizontal = peers.filter(
      (pair) => position(pair) === position(edge),
    );
    return (horizontal.indexOf(edge) - (horizontal.length - 1) / 2) * 16;
  }
  return (
    (peers.indexOf(edge) - (peers.length - 1) / 2) *
    Math.min(42, (1.65 * size) / Math.max(1, peers.length - 1))
  );
}

// Adjacent layers share a channel. Longer links follow the outside rails.
function draw() {
  const bounds = map.getBoundingClientRect();
  function center(id) {
    const b = nodes.get(id).getBoundingClientRect();
    return {
      x: b.left - bounds.left + b.width / 2,
      y: b.top - bounds.top + b.height / 2,
      w: b.width / 2,
      h: b.height / 2,
    };
  }
  for (const edge of edges) {
    const { from, to, line } = edge;
    const a = center(from),
      b = center(to);
    const dx = Math.sign(b.x - a.x),
      dy = Math.sign(b.y - a.y);
    const distance = Math.abs(level.get(from) - level.get(to));
    let path;
    if (distance === 0) {
      path = `M${a.x + dx * a.w} ${a.y + port(edge, from, to, a.h)} H${b.x - dx * (b.w + 3)}`;
    } else if (distance === 1) {
      // Keep requests separate from subscriptions on the same pair.
      a.x += port(edge, from, to, a.w);
      b.x += port(edge, to, from, b.w);
      const start = a.y + dy * a.h;
      const end = b.y - dy * (b.h + 3);
      const bend = (end - start) * 0.39;
      path = `M${a.x} ${start} C${a.x} ${start + bend} ${b.x} ${end - bend} ${b.x} ${end}`;
    } else {
      const tier = nodes.get(from).parentElement.getBoundingClientRect();
      // Feed APIs flank the gateway and identity. Kafka fans out around
      // the matching layer, while history writes continue down to storage.
      const fanout = from === "kafka";
      const left =
        (fanout ? b.x : a.x) < tier.left - bounds.left + tier.width / 2;
      const side = left ? -1 : 1;
      const boundary = (left ? tier.left : tier.right) - bounds.left;
      const rail = boundary + side * (fanout ? 4 : 10);
      if (fanout) {
        b.x += side * 0.4 * b.w;
        path = `M${a.x + side * a.w} ${a.y} H${rail} V${b.y + b.h + 10} H${b.x} V${b.y + b.h + 3}`;
      } else {
        const start = a.y + a.h;
        path = `M${a.x} ${start} v15 H${rail} V${b.y} H${b.x + side * (b.w + 3)}`;
      }
    }
    line.classList.toggle("bypass", from === "identity" && to === "postgres");
    line.setAttribute("d", path);
  }
}
new ResizeObserver(draw).observe(map);

function selectNode(id) {
  if (selected === id) return;
  selected = id;
  const [name, kind, description, doc] = systems[id];
  document.querySelector("#component").textContent = name;
  document.querySelector("#layer").textContent = kind;
  document.querySelector("#description").textContent = description;
  document.querySelector("#reference").href =
    "https://github.com/nelsontss/exchange-rs/blob/main/docs/" + doc + ".md";
  const connections = document.querySelector("#connections");
  connections.replaceChildren();
  for (const [key, node] of nodes) {
    node.setAttribute("aria-pressed", String(key === id));
    node.classList.remove("neighbor");
  }
  for (const { from, to, label, line, kind } of edges) {
    const active = from === id || to === id;
    line.classList.toggle("active", active);
    if (!active) continue;
    wires.append(line);
    const other = from === id ? to : from;
    nodes.get(other).classList.add("neighbor");
    const button = document.createElement("button");
    button.className = kind;
    button.textContent =
      (from === id ? "→ " : "← ") + systems[other][0] + " · " + label;
    button.setAttribute(
      "aria-label",
      systems[from][0] +
        " to " +
        systems[to][0] +
        ", " +
        button.className +
        ", " +
        label,
    );
    button.onclick = () => {
      unpin.hidden = false;
      nodes.get(other).focus();
    };
    connections.append(button);
  }
  readings();
}

function readings() {
  const data = measurements[selected];
  const table = document.querySelector("#readings");
  table.replaceChildren();
  if (!data) {
    table.textContent =
      selected === "wal" || (selected === "s3" && measurements.tunnel)
        ? "Included in engine metrics"
        : "No container sample";
    return;
  }
  const list = document.createElement("dl");
  table.append(list);
  const rows = [
    [systems[selected][4], data.ops, ""],
    ["CPU · 100% per core", data.cpu, "%"],
    ["Memory", data.memory, " MiB"],
    ["Disk read · total", data.read, " MiB"],
    ["Disk written · total", data.written, " MiB"],
  ];
  for (const [label, value, unit] of rows) {
    if (!label) continue;
    const term = document.createElement("dt"),
      reading = document.createElement("dd");
    term.textContent = label;
    reading.textContent = Number.isFinite(value)
      ? value.toFixed(2) + unit
      : "—";
    list.append(term, reading);
  }
}

function renderDisk(disk) {
  const panel = document.querySelector(".disk");
  panel.hidden = true;
  if (!disk) return;
  const { totalMiB, usedMiB, availableMiB, usedPercent } = disk;
  if (
    ![totalMiB, usedMiB, availableMiB, usedPercent].every(
      (v) => Number.isFinite(v) && v >= 0,
    ) ||
    !totalMiB ||
    usedMiB > totalMiB ||
    availableMiB > totalMiB ||
    usedPercent > 100
  )
    return;
  const gib = (mib) => (mib / 1024).toFixed(2);
  const meter = document.querySelector("#disk-usage");
  meter.value = usedPercent;
  document.querySelector("#disk-summary").textContent =
    `${usedPercent.toFixed(1)}% used · ${gib(availableMiB)} GiB available of ${gib(totalMiB)} GiB`;
  panel.hidden = false;
}

function renderSnapshot(snapshot) {
  const age = Date.now() - snapshot?.sampledAt;
  const fresh = age >= -5000 && age < 35000 && snapshot?.services;
  renderDisk(fresh ? snapshot.disk : null);
  measurements = fresh ? snapshot.services : {};
  document.querySelector("#sample").textContent =
    fresh && Object.keys(measurements).length
      ? "Sampled " + new Date(snapshot.sampledAt).toLocaleTimeString()
      : "Metrics unavailable";
  for (const [id, node] of nodes) {
    const data = measurements[id];
    node.querySelector("small").textContent = Number.isFinite(data?.ops)
      ? data.ops.toFixed(1) + " ops/s"
      : Number.isFinite(data?.cpu)
        ? data.cpu.toFixed(1) + "% CPU"
        : id === "wal" || (id === "s3" && measurements.tunnel)
          ? "Engine disk"
          : "No sample";
  }
  readings();
}
selectNode("engine-pod");
renderSnapshot();
