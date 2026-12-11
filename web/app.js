"use strict";
const el = id => document.getElementById(id);
const socket = new WebSocket((location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/ws");
let peer, stream, recording = false, busy = false, ready = false, worker = "";
let roomInfo = "";
const send = frame => socket.send(JSON.stringify(frame));
const status = text => { el("state").textContent = text; };
function controls() {
  el("send").disabled = !ready || busy || recording;
  el("mic").disabled = !ready || busy || Boolean(peer);
  el("talk").disabled = !ready || busy || peer?.connectionState !== "connected";
  el("talk").textContent = recording ? "Terminer le tour" : "Parler";
}
function line(who, text) {
  const item = document.createElement("li"), author = document.createElement("strong");
  author.textContent = who + " · ";
  item.append(author, document.createTextNode(text));
  el("events").append(item);
  item.scrollIntoView({block:"nearest"});
}
function releaseMic() {
  stream?.getTracks().forEach(t => t.stop());
  if (peer) { peer.onconnectionstatechange = null; peer.close(); }
  peer = null; stream = null; recording = false;
}
socket.onmessage = async ({data}) => {
  try {
    const msg = JSON.parse(data);
    if (msg.type === "ready") {
      ready = true;
      roomInfo = msg.mode + " · " + msg.gateway + " · room " + msg.room;
      el("route").textContent = roomInfo;
      status(msg.mode === "fixture" ? "Répétition locale. Le micro reçoit une tonalité en réponse." : "OpenAI · voix de synthèse générée par IA. La voix et le texte partagent cette conversation.");
    } else if (msg.type === "answer") {
      await peer.setRemoteDescription({type:"answer",sdp:msg.sdp});
    } else if (msg.type === "recording") {
      stream.getAudioTracks()[0].enabled = true; recording = true; busy = false; status("Micro ouvert. Clique sur « Terminer le tour » après ta question.");
    } else if (msg.type === "reply") {
      if (msg.source === "voice") line("Micro",msg.transcript);
      line("Agent",msg.text);
      worker = msg.worker;
      el("route").textContent = roomInfo + " → " + worker;
      if (msg.source === "chat") { busy = false; status(""); }
    } else if (msg.type === "played") { busy = false; status(""); }
    else if (msg.type === "error") { busy = false; recording = false; status(msg.message); }
  } catch (error) { status(error.message); busy = false; }
  controls();
};
socket.onclose = () => { ready = false; releaseMic(); controls(); status("Session fermée. Recharge la page pour ouvrir une nouvelle room."); };
document.querySelector("form").onsubmit = event => {
  event.preventDefault();
  if (el("send").disabled) return;
  const text = el("text").value.trim(); if (!text) return;
  send({type:"chat",text}); line("Toi",text); el("text").value = ""; busy = true; controls(); status("Tour en cours…");
};
el("mic").onclick = async () => {
  busy = true; controls();
  try {
    const config = await (await fetch("/config")).json();
    stream = await navigator.mediaDevices.getUserMedia({audio:{echoCancellation:true}});
    stream.getAudioTracks()[0].enabled = false;
    peer = new RTCPeerConnection(config.rtc);
    peer.ontrack = ({track}) => { el("player").srcObject = new MediaStream([track]); el("player").play().catch(() => status("Autorise la lecture audio.")); };
    peer.onconnectionstatechange = () => {
      if (peer.connectionState === "connected") { busy = false; status("Micro connecté. Clique sur « Parler »."); }
      if (peer.connectionState === "failed") { busy = false; status("Échec ICE. Vérifie le relais TURN puis recharge la page."); }
      controls();
    };
    peer.addTrack(stream.getAudioTracks()[0],stream);
    await peer.setLocalDescription(await peer.createOffer());
    await new Promise((resolve, reject) => {
      if (peer.iceGatheringState === "complete") return resolve();
      const timer = setTimeout(() => reject(new Error("Délai d’attente TURN dépassé.")),12000);
      peer.onicegatheringstatechange = () => { if (peer.iceGatheringState === "complete") { clearTimeout(timer); resolve(); } };
    });
    send({type:"offer",sdp:peer.localDescription.sdp});
    status("Connexion WebRTC…");
  } catch (error) { releaseMic(); busy = false; status(error.message); controls(); }
};
el("talk").onclick = () => {
  busy = true;
  send({type:recording ? "stop" : "record"});
  if (recording) { stream.getAudioTracks()[0].enabled = false; recording = false; status("Transcription et réponse en cours…"); }
  controls();
};
window.addEventListener("pagehide", () => { socket.close(); releaseMic(); });
