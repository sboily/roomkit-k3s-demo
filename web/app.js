"use strict";
const el = id => document.getElementById(id);
const socket = new WebSocket((location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/ws");
const names = {you: "You", "you-voice": "You · voice", text: "Agent", voice: "Agent · voice"};
const log = el("events"), scroller = el("scroller");
let ready = false, busy = false, picked = null, peer = null, stream = null, live = false, route = "";
// The call being dialed, and the gateway's number for the call under way.
let dialing = false, callNumber = null;
// Room events arrive through a hook and may follow the end of their turn: keep the turn's note after the reply.
let pendingTurn = null, turnTimer = 0;
const send = frame => socket.send(JSON.stringify(frame));
// The gateway names each problem with a code; the page words it.
const problems = {
  turn_failed: "The turn failed. See the gateway logs.",
  voice_turn_failed: "The voice turn failed. See the gateway logs.",
  voice_failed: "The voice session did not start. See the gateway logs.",
  one_call: "One call at a time.",
  too_long: "Message too long.",
  too_heavy: "Image too large.",
  image_type: "Send a PNG, JPEG, WebP or GIF image.",
  empty: "Empty message.",
};
const status = text => { el("state").textContent = text; };
const short = pod => pod.split("-").pop();

// The log scrolls inside the page. It follows new messages while the reader
// is at the bottom, and offers a way back down when they scrolled up.
let stuck = true;
scroller.addEventListener("scroll", () => {
  stuck = scroller.scrollHeight - scroller.scrollTop - scroller.clientHeight < 60;
  if (stuck) el("latest").classList.remove("on");
});
function follow() {
  if (stuck) scroller.scrollTop = scroller.scrollHeight;
  else el("latest").classList.add("on");
}
el("latest").onclick = () => { stuck = true; follow(); el("latest").classList.remove("on"); };

// Something written or picked: the round button sends. Otherwise it talks,
// and during a call it hangs up.
function controls() {
  const drafted = Boolean(el("text").value.trim() || picked);
  el("send").disabled = !ready || busy;
  el("send").hidden = !drafted;
  for (const idea of el("ideas").querySelectorAll("button")) idea.disabled = !ready || busy;
  el("call").disabled = !ready || dialing;
  el("call").hidden = drafted && !peer;
  el("call").classList.toggle("on", Boolean(peer));
  el("call").setAttribute("aria-label", peer ? "Hang up" : "Talk");
  el("call").title = peer ? "Hang up" : "Talk to the agent";
}

function add(kind, who, text, image) {
  const item = document.createElement("li");
  item.className = kind;
  if (who) {
    const label = document.createElement("span");
    label.className = "who";
    label.textContent = who;
    item.append(label);
  }
  const body = document.createElement("span");
  body.className = "text";
  body.textContent = text || "";
  item.append(body);
  if (image) {
    const img = document.createElement("img");
    img.src = image;
    img.alt = text || "Image";
    img.onload = follow;
    item.append(img);
  }
  log.append(item);
  if (working) log.append(working);
  follow();
  return item;
}
const note = (text, extra = "") => add("meta " + extra, "", text);

// While a turn runs, a bubble on the agent's side shows it working, and what on.
let working = null;
const doing = {
  locate_agent: "Locating its pod",
  switch_pod: "Switching pod",
  generate_image: "Drawing",
  activate_skill: "Reading the platform skill",
  read_skill_reference: "Reading the platform skill",
};
function work(via, what = "Thinking") {
  if (!working) {
    working = document.createElement("li");
    working.setAttribute("aria-label", "The agent is working");
    working.innerHTML = '<span class="dots" aria-hidden="true"><i></i><i></i><i></i></span><span class="what"></span>';
  }
  working.className = "working" + (via === "voice" ? " voice" : "");
  working.querySelector(".what").textContent = what;
  log.append(working);
  follow();
}
function doingNow(what) {
  if (working) working.querySelector(".what").textContent = what;
}
function rest() {
  working?.remove();
  working = null;
}

function kind(who) {
  if (who === "you") return "you";
  if (who === "you-voice") return "you voice";
  return who === "voice" ? "voice" : "agent";
}

// Spoken words come over the call's data channel, in the order GPT-Live
// hears and says them. A partial transcript carries the new words; a
// speaker's final transcript, sent once they paused, closes their bubble.
// Three rules keep the log in the order people spoke:
// - the user's words reach the page about 1.3 s after they are said, so a
//   user bubble opening just after the agent's goes above it;
// - when the agent goes on after the user cut in, its words open a new
//   bubble under the user's;
// - a closed bubble joins the one above it when the same speaker said both
//   and nothing came between.
const LAG = 1500;
const voices = {user: null, assistant: null};
let lastUser = null, lastAgent = null;
// Whether `later` stands below `item` in the log.
const below = (later, item) => Boolean(item && later?.isConnected && item.compareDocumentPosition(later) & Node.DOCUMENT_POSITION_FOLLOWING);

function open(role) {
  const who = role === "user" ? "you-voice" : "voice";
  const item = add(kind(who) + " live", names[who], "");
  item.dataset.who = who;
  item.opened = Date.now();
  if (role === "user") {
    if (lastAgent?.isConnected && !below(lastUser, lastAgent) && item.opened - lastAgent.opened < LAG) log.insertBefore(item, lastAgent);
    lastUser = item;
  } else {
    lastAgent = item;
  }
  return item;
}
function seal(item) {
  item.classList.remove("live");
  item.joined = false;
  const text = item.querySelector(".text").textContent.trim();
  const previous = item.previousElementSibling;
  if (!text) {
    item.remove();
    return;
  }
  item.querySelector(".text").textContent = text;
  if (previous?.dataset.who === item.dataset.who && !previous.classList.contains("live") && !previous.querySelector("img")) {
    previous.querySelector(".text").append((/^[,.!?…]/.test(text) ? "" : " ") + text);
    item.remove();
    if (lastUser === item) lastUser = previous;
    if (lastAgent === item) lastAgent = previous;
  }
}
function heard(role, words) {
  let item = voices[role], cut = false;
  if (item && role === "assistant" && below(lastUser, item)) {
    seal(item);
    item = null;
    cut = true;
  }
  if (!item) {
    item = voices[role] = open(role);
    // Still the same answer for GPT-Live: its final transcript covers both bubbles.
    if (cut) item.joined = true;
  }
  const body = item.querySelector(".text");
  body.append(body.textContent ? words : words.trimStart());
  follow();
}
function done(role, text) {
  let item = voices[role];
  voices[role] = null;
  text = text.trim();
  if (!item) {
    if (!text) return;
    item = open(role);
    item.querySelector(".text").textContent = text;
  } else if (text && !item.joined) {
    item.querySelector(".text").textContent = text;
  }
  seal(item);
  follow();
}

function flushTurn() {
  clearTimeout(turnTimer);
  if (!pendingTurn) return;
  turned(pendingTurn);
  pendingTurn = null;
}
function turned(msg) {
  note((msg.via === "voice" ? "voice turn served by " : "turn served by ") + msg.worker + " · " + msg.ms + " ms");
  if (msg.moved) note("the conversation moves to " + msg.moved + " on the next turn", "move");
  el("route").textContent = route + " → " + (msg.moved || msg.worker);
}

function pool(msg) {
  const chips = msg.workers.map(name => {
    const chip = document.createElement("span");
    chip.className = "pod" + (name === msg.holder ? " held" : "");
    chip.textContent = short(name);
    chip.title = name + (name === msg.holder ? " · holds this room" : "");
    return chip;
  });
  const label = document.createElement("span");
  label.textContent = msg.workers.length + (msg.workers.length > 1 ? " workers" : " worker");
  el("pool").replaceChildren(label, ...chips);
}

socket.onmessage = async ({data}) => {
  try {
    const msg = JSON.parse(data);
    if (msg.type === "ready") {
      ready = true;
      route = msg.mode + " · gateway " + msg.gateway + " · room " + msg.room.slice(0, 8);
      el("route").textContent = route;
    } else if (msg.type === "message") {
      if (msg.who === "text" && !msg.image) rest();
      add(kind(msg.who), names[msg.who] ?? msg.who, msg.text, msg.image).dataset.who = msg.who;
      if (msg.who === "text" && !msg.image) flushTurn();
    } else if (msg.type === "working") {
      work(msg.via);
    } else if (msg.type === "tool") {
      note("tool " + msg.name);
      doingNow(doing[msg.name] ?? "Running " + msg.name);
    } else if (msg.type === "lost") {
      doingNow("Replaying on a live worker");
      note((msg.via === "voice" ? "voice turn" : "turn") + " lost with its worker · replaying on a live worker", "lost");
      if (msg.via !== "voice") status("A worker crashed. Replaying the turn…");
    } else if (msg.type === "turn") {
      rest();
      if (msg.via === "voice") turned(msg);
      else {
        busy = false;
        pendingTurn = msg;
        turnTimer = setTimeout(flushTurn, 1000);
        status("");
      }
    } else if (msg.type === "pool") {
      pool(msg);
    } else if (msg.type === "answer") {
      // A call hung up while it was ringing takes no answer.
      if (peer) {
        callNumber = msg.call;
        await peer.setRemoteDescription({type: "answer", sdp: msg.sdp});
      }
    } else if (msg.type === "voice" && msg.call === callNumber) {
      // The last frames of a call already hung up are not this call's.
      live = msg.state === "live";
      if (live) status("Call in progress: talk freely. Try “switch pod”.");
      else { send({type: "hangup"}); hangup(); status("Call ended."); controls(); }
    } else if (msg.type === "error") {
      rest();
      busy = false;
      add("error", "", problems[msg.code] ?? msg.message);
      status("");
    }
  } catch (error) { busy = false; status(error.message); }
  controls();
};
socket.onclose = () => { ready = false; rest(); hangup(); controls(); status("Session closed. Reload the page to open a new room."); };

function pick(file) {
  picked = file;
  const preview = el("preview"), img = preview.querySelector("img");
  if (img.src) URL.revokeObjectURL(img.src);
  if (file) img.src = URL.createObjectURL(file); else img.removeAttribute("src");
  preview.classList.toggle("on", Boolean(file));
  el("file").value = "";
  controls();
}

// The browser sends at most 1280 px of JPEG: a phone photo stays well under the gateway's limit.
async function encode(file) {
  const bitmap = await createImageBitmap(file);
  const scale = Math.min(1, 1280 / Math.max(bitmap.width, bitmap.height));
  const canvas = document.createElement("canvas");
  canvas.width = Math.round(bitmap.width * scale);
  canvas.height = Math.round(bitmap.height * scale);
  const context = canvas.getContext("2d");
  context.fillStyle = "#fff";
  context.fillRect(0, 0, canvas.width, canvas.height);
  context.drawImage(bitmap, 0, 0, canvas.width, canvas.height);
  const blob = await new Promise(resolve => canvas.toBlob(resolve, "image/jpeg", 0.85));
  const url = await new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(reader.result);
    reader.onerror = () => reject(new Error("Could not read the image."));
    reader.readAsDataURL(blob);
  });
  return url.slice(url.indexOf(",") + 1);
}

async function submit(text) {
  if (!ready || busy || (!text && !picked)) return;
  busy = true; controls();
  try {
    const frame = {type: "chat", text};
    if (picked) frame.image = await encode(picked);
    send(frame);
    el("text").value = "";
    pick(null);
    stuck = true;
    work("chat");
  } catch (error) { busy = false; status(error.message); controls(); }
}
el("composer").onsubmit = event => { event.preventDefault(); submit(el("text").value.trim()); };
for (const idea of el("ideas").querySelectorAll("button")) idea.onclick = () => submit(idea.textContent);
el("text").oninput = controls;
el("file").onchange = () => pick(el("file").files[0] ?? null);
el("unpick").onclick = () => pick(null);
document.addEventListener("paste", event => {
  const file = [...event.clipboardData.files].find(f => f.type.startsWith("image/"));
  if (file) pick(file);
});
document.addEventListener("dragover", event => { event.preventDefault(); document.body.classList.add("drop"); });
document.addEventListener("dragleave", event => { if (!event.relatedTarget) document.body.classList.remove("drop"); });
document.addEventListener("drop", event => {
  event.preventDefault();
  document.body.classList.remove("drop");
  const file = [...event.dataTransfer.files].find(f => f.type.startsWith("image/"));
  if (file) pick(file);
});

// The realtime channel sends partial transcripts on the WebRTC data channel.
function caption(message) {
  if (message.type !== "transcription" || !(message.role in voices)) return;
  if (message.is_final) done(message.role, message.text || "");
  else if (message.text) heard(message.role, message.text);
}

function hangup() {
  stream?.getTracks().forEach(track => track.stop());
  if (peer) { peer.onconnectionstatechange = null; peer.close(); }
  peer = null; stream = null; live = false; callNumber = null;
  // What was said before the hang-up stays.
  for (const role in voices) {
    if (voices[role]) seal(voices[role]);
    voices[role] = null;
  }
}

async function gathered(connection) {
  if (connection.iceGatheringState === "complete") return;
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("TURN relay timed out.")), 12000);
    connection.onicegatheringstatechange = () => {
      if (connection.iceGatheringState === "complete") { clearTimeout(timer); resolve(); }
    };
  });
}

el("call").onclick = async () => {
  // A second click while the microphone prompt is open would dial twice.
  if (dialing) return;
  if (peer) { send({type: "hangup"}); hangup(); status("Call ended."); controls(); return; }
  dialing = true;
  status("Connecting the microphone…");
  controls();
  try {
    const config = await (await fetch("/config")).json();
    stream = await navigator.mediaDevices.getUserMedia({audio: {channelCount: 1, echoCancellation: true, noiseSuppression: true}});
    peer = new RTCPeerConnection(config.rtc);
    controls();
    peer.ontrack = ({track}) => {
      el("player").srcObject = new MediaStream([track]);
      el("player").play().catch(() => status("Allow audio playback."));
    };
    peer.createDataChannel("text").onmessage = ({data}) => { try { caption(JSON.parse(data)); } catch {} };
    peer.onconnectionstatechange = () => {
      if (peer?.connectionState === "failed") { send({type: "hangup"}); hangup(); status("ICE failed. Check the TURN relay, then reload the page."); controls(); }
    };
    peer.addTrack(stream.getAudioTracks()[0], stream);
    await peer.setLocalDescription(await peer.createOffer());
    await gathered(peer);
    send({type: "offer", sdp: peer.localDescription.sdp});
    status("Opening the voice session…");
  } catch (error) { hangup(); status(error.message); }
  dialing = false;
  controls();
};
window.addEventListener("pagehide", () => { socket.close(); hangup(); });
