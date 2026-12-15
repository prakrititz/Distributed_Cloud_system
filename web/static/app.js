/* On Store, the web page of the object store.
 *
 * Talks only to its own address: nginx passes /api/... and /version on to the
 * controller (web/nginx/default.conf.template). The API key goes in the
 * Authorization header of every request and is kept in sessionStorage only
 * (gone when the tab is closed).
 *
 * Safety: everything that comes from the server (file names, metadata, client
 * names) is put on the page as TEXT (textContent, via el() below), never as
 * HTML, so a file named "<img onerror=...>" is just shown as that name. The
 * Content-Security-Policy header backs this up: only this script may run.
 */
"use strict";

const KEY_STORAGE = "onstore.apiKey";
const NODES_EVERY_MS = 3000;          // the cluster tab refreshes the workers this often
const REPLICATION_EVERY_MS = 10000;   // ... and the replication health this often
const VERSIONS_EVERY_MS = 30000;

const $ = (id) => document.getElementById(id);

const state = {
  key: sessionStorage.getItem(KEY_STORAGE) || "",
  me: null,
  tab: "files",
  timers: [],
};

// --------------------------------------------------------------- helpers
/** el("td", {class: "num", text: "5 KB"}, child, ...): a new element. */
function el(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(props)) {
    if (value === undefined || value === null || value === false) continue;
    if (key === "class") node.className = value;
    else if (key === "text") node.textContent = value;
    else if (key.startsWith("on")) node.addEventListener(key.slice(2), value);
    else node.setAttribute(key, value === true ? "" : value);
  }
  for (const child of children.flat(Infinity)) {
    if (child === null || child === undefined || child === false) continue;
    node.append(child instanceof Node ? child : String(child));
  }
  return node;
}

class ApiError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

/** A request to the API with the key; throws ApiError with the server's message. */
async function api(path, options = {}) {
  const headers = new Headers(options.headers || {});
  if (state.key) headers.set("Authorization", `Bearer ${state.key}`);
  let response;
  try {
    response = await fetch(path, { ...options, headers });
  } catch (_) {
    throw new ApiError(0, "The server cannot be reached");
  }
  if (!response.ok) {
    let message = `${response.status} ${response.statusText}`;
    try {
      const body = await response.json();
      if (body && body.error) message = body.error;
    } catch (_) { /* not JSON (e.g. a proxy's error page) */ }
    throw new ApiError(response.status, message);
  }
  return response;
}

const getJson = async (path) => (await api(path)).json();

function formatBytes(n) {
  if (n === null || n === undefined) return "–";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let i = 0;
  while (n >= 1024 && i < units.length - 1) { n /= 1024; i += 1; }
  return `${i === 0 ? n : n.toFixed(n < 10 ? 1 : 0)} ${units[i]}`;
}

function formatDate(text) {
  if (!text) return "–";
  const date = new Date(text);
  return Number.isNaN(date.getTime()) ? text : date.toLocaleString();
}

let toastTimer = null;
function toast(message, isError = false) {
  const box = $("toast");
  box.textContent = message;
  box.className = isError ? "error" : "";
  box.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { box.hidden = true; }, isError ? 7000 : 4000);
}

/** Run an action from a button: disabled while it runs, errors shown. */
async function busy(button, action) {
  const label = button.textContent;
  button.disabled = true;
  button.textContent = "…";
  try {
    await action();
  } catch (e) {
    if (e.status === 401) return signOut("Your key is no longer accepted. Sign in again.");
    toast(e.message, true);
  } finally {
    button.disabled = false;
    button.textContent = label;
  }
}

// ------------------------------------------------------- signing in / out
async function start() {
  stopTimers();
  try {
    state.me = await getJson("/api/v1/me");
  } catch (e) {
    $("loading").hidden = true;
    if (e.status === 401) return showSignIn(state.key ? "That key was not accepted." : "");
    return showSignIn(`The store cannot be reached right now (${e.message}).`);
  }
  showApp();
}

function showSignIn(message = "") {
  stopTimers();
  $("loading").hidden = true;
  $("app").hidden = true;
  $("who").hidden = true;
  $("sign-in").hidden = false;
  $("sign-in-error").textContent = message;
  $("sign-in-error").hidden = !message;
}

function signOut(message = "") {
  state.key = "";
  state.me = null;
  sessionStorage.removeItem(KEY_STORAGE);
  $("new-key").hidden = true;
  showSignIn(message);
}

function useKey(key) {
  state.key = key.trim();
  sessionStorage.setItem(KEY_STORAGE, state.key);
}

function showApp() {
  const me = state.me;
  $("loading").hidden = true;
  $("sign-in").hidden = true;
  $("app").hidden = false;
  $("who").hidden = false;
  $("who-name").textContent = me.authenticated ? me.client_id : "everyone";
  $("who-role").textContent = !me.authenticated ? "no authentication" : me.admin ? "admin" : "client";
  $("sign-out").hidden = !me.authenticated;
  $("cluster-tab").hidden = !me.admin;
  showTab(me.admin || state.tab !== "cluster" ? state.tab : "files");
}

async function register(event) {
  event.preventDefault();
  const name = $("register-name").value.trim();
  const button = event.submitter || $("register-form").querySelector("button");
  await busy(button, async () => {
    const response = await fetch("/api/v1/clients", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(name ? { client_id: name } : {}),
    });
    const body = await response.json().catch(() => ({}));
    if (response.status !== 201) {
      $("sign-in-error").textContent = body.error || `${response.status} ${response.statusText}`;
      $("sign-in-error").hidden = false;
      return;
    }
    useKey(body.api_key);
    $("new-key-value").textContent = body.api_key;
    $("new-key").hidden = false;
    $("register-form").reset();
    await start();
  });
}

// ---------------------------------------------------------------- tabs
function showTab(name) {
  state.tab = name;
  for (const button of document.querySelectorAll(".tabs [data-tab]")) {
    button.classList.toggle("active", button.dataset.tab === name);
    button.setAttribute("aria-selected", String(button.dataset.tab === name));
  }
  for (const tab of ["files", "activity", "cluster"]) $(`tab-${tab}`).hidden = tab !== name;
  stopTimers();
  if (name === "files") loadFiles();
  if (name === "activity") loadActivity();
  if (name === "cluster") {
    loadNodes();
    loadReplication();
    every(NODES_EVERY_MS, loadNodes);
    every(REPLICATION_EVERY_MS, loadReplication);
  }
}

function every(ms, task) {
  state.timers.push(setInterval(() => { if (!document.hidden) task(); }, ms));
}

function stopTimers() {
  state.timers.forEach(clearInterval);
  state.timers = [];
}

// --------------------------------------------------------------- files
async function loadFiles() {
  try {
    const [files, me] = await Promise.all([getJson("/api/v1/objects"), getJson("/api/v1/me")]);
    state.me = me;
    $("files-body").replaceChildren(...files.map(fileRow));
    $("files-empty").hidden = files.length > 0;
    $("file-count").textContent = `${files.length} file${files.length === 1 ? "" : "s"}`;
    $("usage").textContent = me.authenticated
      ? `· you store ${formatBytes(me.stored_bytes)}${me.quota_bytes ? ` of ${formatBytes(me.quota_bytes)}` : ""}`
      : "";
  } catch (e) {
    if (e.status === 401) return signOut("Your key is no longer accepted. Sign in again.");
    toast(e.message, true);
  }
}

/** May the signed-in client change (delete, share) this object? */
function mayChange(owner) {
  const me = state.me;
  return !me.authenticated || me.admin || owner === me.client_id;
}

/** What the upload scanner said, as the API gives it (clean, infected, ...). */
const SCAN_LABELS = {
  clean: "clean", infected: "infected", sensitive: "secrets inside", pending: "scanning…",
  unscannable: "not scanned", off: "–",
};

function scanChip(status) {
  return el("span", { class: `chip scan-${status}`, text: SCAN_LABELS[status] || status });
}

/** The API refuses these downloads; the button says so instead of failing. */
function downloadBlocked(file) {
  if (file.scan === "infected") return "Quarantined: the scanner found malware";
  if (file.scan === "sensitive" && !mayChange(file.owner)) return "Holds secrets: only its owner may download it";
  return null;
}

function fileRow(file) {
  const owner = file.owner === state.me.client_id ? "you" : (file.owner || "–");
  const blocked = downloadBlocked(file);
  return el("tr", {},
    el("td", {}, el("button", { type: "button", class: "link", text: file.name,
                                onclick: () => showDetails(file.object_id) })),
    el("td", { class: "num", text: formatBytes(file.size) }),
    el("td", { class: "muted", text: file.content_type }),
    el("td", { class: "muted", text: formatDate(file.created_at) }),
    el("td", { text: owner }),
    el("td", {}, scanChip(file.scan || "off")),
    el("td", { class: "actions" },
      el("button", { type: "button", class: "small", text: "Download", disabled: blocked !== null,
                     title: blocked || "",
                     onclick: (event) => busy(event.currentTarget, () => download(file)) }),
      mayChange(file.owner)
        ? el("button", { type: "button", class: "small danger", text: "Delete",
                         onclick: (event) => busy(event.currentTarget, () => remove(file)) })
        : null));
}

/** Parse "key=value" lines into an object. */
function parseMetadata(text) {
  const result = {};
  for (const [i, raw] of text.split("\n").entries()) {
    const line = raw.trim();
    if (!line) continue;
    const at = line.indexOf("=");
    if (at <= 0) throw new Error(`Metadata line ${i + 1} is not key=value: "${line}"`);
    result[line.slice(0, at).trim()] = line.slice(at + 1).trim();
  }
  return result;
}

/** The file is the request body (a "raw" upload): the controller stores it
 * chunk by chunk while it arrives. XMLHttpRequest, for the progress bar. */
function sendFile(file, metadata, onProgress) {
  return new Promise((resolve, reject) => {
    const params = new URLSearchParams({ name: file.name });
    if (Object.keys(metadata).length) params.set("metadata", JSON.stringify(metadata));
    const xhr = new XMLHttpRequest();
    xhr.open("POST", `/api/v1/objects?${params}`);
    if (state.key) xhr.setRequestHeader("Authorization", `Bearer ${state.key}`);
    xhr.setRequestHeader("Content-Type", file.type || "application/octet-stream");
    xhr.upload.onprogress = (e) => { if (e.lengthComputable) onProgress(e.loaded / e.total); };
    xhr.onload = () => {
      let body = null;
      try { body = JSON.parse(xhr.responseText); } catch (_) { /* not JSON */ }
      if (xhr.status === 201) resolve(body);
      else reject(new ApiError(xhr.status, (body && body.error) || `${xhr.status} ${xhr.statusText}`));
    };
    xhr.onerror = () => reject(new ApiError(0, "The upload was interrupted"));
    xhr.send(file);
  });
}

async function upload(event) {
  event.preventDefault();
  const file = $("upload-file").files[0];
  if (!file) return;
  let metadata;
  try {
    metadata = parseMetadata($("upload-metadata").value);
  } catch (e) {
    return toast(e.message, true);
  }
  const bar = $("upload-bar");
  $("upload-progress").hidden = false;
  bar.style.width = "0%";
  $("upload-status").textContent = `Uploading ${file.name} (${formatBytes(file.size)})…`;
  await busy($("upload-button"), async () => {
    try {
      const meta = await sendFile(file, metadata, (part) => { bar.style.width = `${Math.round(part * 100)}%`; });
      $("upload-status").textContent =
        `Stored ${meta.name}: ${meta.chunk_count} chunk${meta.chunk_count === 1 ? "" : "s"}, ` +
        `${meta.copies_per_chunk} copies of each on different workers.`;
      $("upload-form").reset();
      await loadFiles();
    } catch (e) {
      $("upload-status").textContent = `Not stored: ${e.message}`;
      throw e;
    } finally {
      $("upload-progress").hidden = true;
    }
  });
}

async function download(file) {
  const response = await api(`/api/v1/objects/${encodeURIComponent(file.object_id)}`);
  const blob = await response.blob();
  if (file.size !== undefined && blob.size !== file.size) {
    throw new ApiError(0, `Download of ${file.name} was incomplete; try again`);
  }
  const url = URL.createObjectURL(blob);
  const link = el("a", { href: url, download: file.name });
  document.body.append(link);
  link.click();
  link.remove();
  setTimeout(() => URL.revokeObjectURL(url), 10000);
  toast(`Downloaded ${file.name}`);
}

async function remove(file) {
  if (!window.confirm(`Delete ${file.name}? Every copy of every chunk is removed.`)) return;
  await api(`/api/v1/objects/${encodeURIComponent(file.object_id)}`, { method: "DELETE" });
  toast(`Deleted ${file.name}`);
  await loadFiles();
}

// ------------------------------------------------- one file's details
async function showDetails(objectId) {
  let meta;
  try {
    meta = await getJson(`/api/v1/objects/${encodeURIComponent(objectId)}/metadata`);
  } catch (e) {
    return toast(e.message, true);
  }
  $("details-title").textContent = meta.name;
  $("details-body").replaceChildren(...detailsContent(meta));
  if (!$("details").open) $("details").showModal();
}

function detailsContent(meta) {
  const canChange = mayChange(meta.client_id);
  const facts = [
    ["Object id", meta.object_id], ["Size", formatBytes(meta.size)], ["Type", meta.content_type],
    ["Owner", meta.client_id || "–"], ["Uploaded", formatDate(meta.created_at)],
    ["Changed", formatDate(meta.modified_at)], ["SHA-256", meta.checksum],
    ["Chunks", `${meta.chunk_count} × up to 1 MB, ${meta.copies_per_chunk} copies each`],
    ["Upload scan", SCAN_LABELS[meta.scan.status] || meta.scan.status],
  ];
  const findings = (meta.scan.findings || []).map((f) => f.type === "malware"
    ? `${f.rule}: ${f.description}`
    : `${f.description} at byte ${f.offset}${f.hint ? ` (${f.hint})` : ""}`);
  const parts = [
    el("dl", { class: "facts" }, facts.map(([k, v]) => [el("dt", { text: k }), el("dd", { text: v })])),
    findings.length ? el("h3", { text: "What the scanner found" }) : null,
    findings.length ? el("ul", { class: "findings" }, findings.map((t) => el("li", { text: t }))) : null,
    el("h3", { text: "Where every copy is" }),
    el("div", { class: "table-wrap" }, el("table", {},
      el("thead", {}, el("tr", {}, el("th", { text: "Chunk" }), el("th", { class: "num", text: "Size" }),
                                   el("th", { text: "Copies on" }))),
      el("tbody", {}, meta.chunks.map((c) => el("tr", {},
        el("td", { text: `#${c.index}` }),
        el("td", { class: "num", text: formatBytes(c.size) }),
        el("td", {}, c.replicas.map((w) => el("span", { class: "chip", text: w })))))))),
    el("h3", { text: "Custom metadata" }),
  ];
  const custom = Object.entries(meta.custom || {});
  parts.push(custom.length
    ? el("ul", { class: "pairs" }, custom.map(([k, v]) => el("li", {},
        el("code", { text: k }), " = ", el("span", { text: String(v) }),
        canChange ? el("button", { type: "button", class: "small ghost", text: "Remove",
                                   onclick: (e) => busy(e.currentTarget, () => patchMetadata(meta, { [k]: null })) })
                  : null)))
    : el("p", { class: "muted", text: "None." }));
  if (canChange) {
    const keyInput = el("input", { placeholder: "key", maxlength: "128", required: true });
    const valueInput = el("input", { placeholder: "value", maxlength: "1024" });
    parts.push(el("form", { class: "inline", onsubmit: (e) => {
      e.preventDefault();
      busy(e.submitter, () => patchMetadata(meta, { [keyInput.value.trim()]: valueInput.value }));
    } }, keyInput, valueInput, el("button", { type: "submit", class: "small", text: "Add / change" })));

    const readers = el("input", { value: (meta.readers || []).join(", "), placeholder: "client ids, comma separated" });
    parts.push(
      el("h3", { text: "Shared with" }),
      el("form", { class: "inline", onsubmit: (e) => {
        e.preventDefault();
        busy(e.submitter, () => share(meta, readers.value));
      } }, readers, el("button", { type: "submit", class: "small", text: "Save" })),
      el("p", { class: "muted small-text", text: "Clients listed here may read and download it, nothing else." }));
  }
  return parts;
}

async function patchMetadata(meta, changes) {
  await api(`/api/v1/objects/${encodeURIComponent(meta.object_id)}/metadata`, {
    method: "PATCH", headers: { "Content-Type": "application/json" }, body: JSON.stringify(changes),
  });
  await showDetails(meta.object_id);
}

async function share(meta, text) {
  const readers = text.split(",").map((r) => r.trim()).filter(Boolean);
  await api(`/api/v1/objects/${encodeURIComponent(meta.object_id)}/readers`, {
    method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ readers }),
  });
  toast(readers.length ? `Shared with ${readers.join(", ")}` : "Shared with nobody");
  await showDetails(meta.object_id);
}

// ------------------------------------------------------------ activity
async function loadActivity() {
  try {
    const entries = await getJson("/api/v1/me/activity?limit=100");
    $("activity-body").replaceChildren(...entries.map((a) => el("tr", {},
      el("td", { class: "muted", text: formatDate(a.at) }),
      el("td", {}, el("span", { class: `chip action-${a.action}`, text: a.action })),
      el("td", { text: a.name || "–" }),
      el("td", { class: "num", text: a.size === null || a.size === undefined ? "–" : formatBytes(a.size) }),
      el("td", { class: "muted", text: a.detail || "" }))));
    $("activity-empty").hidden = entries.length > 0;
  } catch (e) {
    if (e.status === 401) return signOut("Your key is no longer accepted. Sign in again.");
    toast(e.message, true);
  }
}

// ------------------------------------------------------------- cluster
async function loadNodes() {
  try {
    const [nodes, cache] = await Promise.all([getJson("/api/v1/nodes"), getJson("/api/v1/cache")]);
    const alive = nodes.filter((n) => n.alive).length;
    $("t-workers").textContent = `${alive}/${nodes.length}`;
    $("workers").replaceChildren(...nodes.map(workerCard));
    $("cache").textContent = cache.enabled
      ? `${cache.chunks} chunk(s), ${formatBytes(cache.used_bytes)} of ${formatBytes(cache.capacity_bytes)}; ` +
        `${cache.hits} hit(s), ${cache.misses} miss(es)` +
        (cache.hit_rate === null || cache.hit_rate === undefined ? "" : `, hit rate ${Math.round(cache.hit_rate * 100)}%`)
      : "Off.";
  } catch (e) {
    $("cluster-status").textContent = `Could not read the workers: ${e.message}`;
  }
}

function workerCard(node) {
  const used = node.alive && node.capacity ? node.used / node.capacity : 0;
  const bar = el("div", { class: "bar" });
  bar.style.width = `${Math.min(100, Math.round(used * 100))}%`;
  return el("div", { class: `worker ${node.alive ? "up" : "down"}` },
    el("div", { class: "worker-head" },
      el("span", { class: "dot", "aria-hidden": "true" }),
      el("strong", { text: node.node }),
      el("span", { class: "muted", text: node.alive ? "alive" : "down" })),
    node.alive
      ? [el("div", { class: "progress thin" }, bar),
         el("div", { class: "muted small-text",
                     text: `${formatBytes(node.used)} of ${formatBytes(node.capacity)} · ${node.chunks} chunk(s)` }),
         el("div", { class: "muted small-text",
                     text: `version ${node.version || "?"} · heartbeat ${node.heartbeat_age ?? "?"} s ago` })]
      : el("div", { class: "muted small-text",
                    text: node.heartbeat_age === null || node.heartbeat_age === undefined
                      ? "no heartbeat" : `last heartbeat ${node.heartbeat_age} s ago` }));
}

async function loadReplication() {
  try {
    const report = await getJson("/api/v1/replication");
    const s = report.summary;
    $("t-healthy").textContent = `${s.healthy}/${s.total_chunks}`;
    $("t-under").textContent = s.under_replicated;
    $("t-unavailable").textContent = s.unavailable;
    const auto = report.auto_repair || {};
    $("auto-repair").textContent = auto.enabled
      ? `automatic repair after ${auto.grace_seconds} s down` +
        (auto.last ? ` · last: ${auto.last.copies_created} copies made (${formatDate(auto.last.at)})` : "")
      : "automatic repair off";
    $("cluster-status").textContent = `Replication checked ${new Date().toLocaleTimeString()}.`;
  } catch (e) {
    $("cluster-status").textContent = `Could not check replication: ${e.message}`;
  }
}

async function repair() {
  const r = await (await api("/api/v1/repair", { method: "POST" })).json();
  toast(`Repair: ${r.chunks_checked} chunk(s) checked, ${r.repaired} repaired, ${r.copies_created} copies made` +
        (r.unrecoverable ? `, ${r.unrecoverable} UNRECOVERABLE` : ""), r.unrecoverable > 0);
  await loadReplication();
}

async function cleanup() {
  const r = await (await api("/api/v1/cleanup", { method: "POST" })).json();
  toast(`Cleanup: ${r.deleted.length} orphaned chunk(s) deleted, ${r.adopted.length} adopted`);
  await loadNodes();
}

// ------------------------------------------------------------ versions
async function showVersions() {
  const describe = async (path) => {
    try {
      const response = await fetch(path, { cache: "no-store" });
      if (!response.ok) return null;
      return await response.json();
    } catch (_) {
      return null;
    }
  };
  const [web, controller] = await Promise.all([describe("/web-version"), describe("/version")]);
  for (const [id, name, info] of [["version-web", "web", web], ["version-controller", "controller", controller]]) {
    const node = $(id);
    if (!info) {
      node.textContent = `${name}: unavailable`;
      continue;
    }
    node.textContent = `${name} ${info.version}`;
    node.title = [`commit ${info.commit || "?"}`, info.build ? `build #${info.build}` : "",
                  info.built_at ? `built ${info.built_at}` : ""].filter(Boolean).join(" · ");
  }
}

// --------------------------------------------------------------- wiring
document.addEventListener("DOMContentLoaded", () => {
  $("key-form").addEventListener("submit", (event) => {
    event.preventDefault();
    useKey($("key-input").value);
    $("key-form").reset();
    start();
  });
  $("register-form").addEventListener("submit", register);
  $("sign-out").addEventListener("click", () => signOut());
  $("copy-key").addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText($("new-key-value").textContent);
      toast("Key copied");
    } catch (_) {
      toast("Copying is not allowed here: select the key and copy it by hand", true);
    }
  });
  $("dismiss-key").addEventListener("click", () => { $("new-key").hidden = true; });
  for (const button of document.querySelectorAll(".tabs [data-tab]")) {
    button.addEventListener("click", () => showTab(button.dataset.tab));
  }
  $("upload-form").addEventListener("submit", upload);
  $("refresh-files").addEventListener("click", loadFiles);
  $("refresh-activity").addEventListener("click", loadActivity);
  $("repair").addEventListener("click", (e) => busy(e.currentTarget, repair));
  $("cleanup").addEventListener("click", (e) => busy(e.currentTarget, cleanup));
  $("details-close").addEventListener("click", () => $("details").close());

  showVersions();
  setInterval(showVersions, VERSIONS_EVERY_MS);
  start();
});
