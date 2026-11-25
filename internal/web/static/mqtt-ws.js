// Minimal self-contained MQTT 3.1.1 client over WebSocket (binary frames).
export class MqttWsClient {
  constructor(url, opts = {}) {
    this.url = url;
    this.clientId = opts.clientId || "twidge-ui-" + Math.random().toString(16).slice(2, 10);
    this.keepAlive = opts.keepAlive || 30;
    this.ws = null;
    this.packetId = 1;
    this.subs = new Map(); // filter -> Set<callback>
    this.rxBuf = new Uint8Array(0);
    this.pingTimer = null;
    this.reconnectTimer = null;
    this.reconnectDelay = 400;
    this.closed = false;
    this.onStatus = opts.onStatus || (() => {});
    this.enc = new TextEncoder();
    this.dec = new TextDecoder();
  }

  connect() {
    this.closed = false;
    this.onStatus("connecting");
    try {
      this.ws = new WebSocket(this.url, ["mqtt"]);
    } catch {
      this.scheduleReconnect();
      return;
    }
    this.ws.binaryType = "arraybuffer";

    this.ws.onopen = () => {
      this.rxBuf = new Uint8Array(0);
      this.sendConnect();
    };

    this.ws.onmessage = (ev) => {
      const chunk = new Uint8Array(ev.data);
      const merged = new Uint8Array(this.rxBuf.length + chunk.length);
      merged.set(this.rxBuf);
      merged.set(chunk, this.rxBuf.length);
      this.rxBuf = merged;
      this.parsePackets();
    };

    this.ws.onclose = () => {
      this.stopPing();
      this.onStatus("disconnected");
      if (!this.closed) this.scheduleReconnect();
    };

    this.ws.onerror = () => {
      // onclose handles reconnect
    };
  }

  close() {
    this.closed = true;
    this.stopPing();
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    if (this.ws) this.ws.close();
  }

  scheduleReconnect() {
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    const delay = this.reconnectDelay;
    this.reconnectDelay = Math.min(3000, Math.round(this.reconnectDelay * 1.5));
    this.reconnectTimer = setTimeout(() => this.connect(), delay);
  }

  sendConnect() {
    const cid = this.enc.encode(this.clientId);
    const varHeader = new Uint8Array([
      0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, // "MQTT"
      0x04, // Protocol level 4 (3.1.1)
      0x02, // Clean session
      (this.keepAlive >> 8) & 0xff,
      this.keepAlive & 0xff,
    ]);
    const payload = new Uint8Array(2 + cid.length);
    payload[0] = (cid.length >> 8) & 0xff;
    payload[1] = cid.length & 0xff;
    payload.set(cid, 2);

    this.sendFrame(0x10, concat(varHeader, payload));
  }

  subscribe(filter, handler) {
    if (!this.subs.has(filter)) this.subs.set(filter, new Set());
    this.subs.get(filter).add(handler);
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.sendSubscribe(filter);
    }
    return () => {
      const set = this.subs.get(filter);
      if (set) {
        set.delete(handler);
        if (set.size === 0) {
          this.subs.delete(filter);
          if (this.ws && this.ws.readyState === WebSocket.OPEN) {
            this.sendUnsubscribe(filter);
          }
        }
      }
    };
  }

  publish(topic, payloadObj, retained = false) {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return false;
    const t = this.enc.encode(topic);
    const body = typeof payloadObj === "string" ? payloadObj : JSON.stringify(payloadObj);
    const p = this.enc.encode(body);
    const header = new Uint8Array(2 + t.length);
    header[0] = (t.length >> 8) & 0xff;
    header[1] = t.length & 0xff;
    header.set(t, 2);
    const flags = 0x30 | (retained ? 0x01 : 0x00);
    this.sendFrame(flags, concat(header, p));
    return true;
  }

  sendSubscribe(filter) {
    this.sendSubscribeMany([filter]);
  }

  sendSubscribeMany(filters) {
    if (!filters || filters.length === 0) return;
    const pid = this.nextPid();
    const parts = [new Uint8Array([(pid >> 8) & 0xff, pid & 0xff])];
    for (const filter of filters) {
      const f = this.enc.encode(filter);
      const item = new Uint8Array(2 + f.length + 1);
      item[0] = (f.length >> 8) & 0xff;
      item[1] = f.length & 0xff;
      item.set(f, 2);
      item[2 + f.length] = 0x00; // QoS 0
      parts.push(item);
    }
    const total = parts.reduce((acc, p) => acc + p.length, 0);
    const body = new Uint8Array(total);
    let offset = 0;
    for (const p of parts) {
      body.set(p, offset);
      offset += p.length;
    }
    this.sendFrame(0x82, body);
  }

  sendUnsubscribe(filter) {
    const pid = this.nextPid();
    const f = this.enc.encode(filter);
    const body = new Uint8Array(2 + 2 + f.length);
    body[0] = (pid >> 8) & 0xff;
    body[1] = pid & 0xff;
    body[2] = (f.length >> 8) & 0xff;
    body[3] = f.length & 0xff;
    body.set(f, 4);
    this.sendFrame(0xa2, body);
  }

  sendPuback(pid) {
    this.sendFrame(0x40, new Uint8Array([(pid >> 8) & 0xff, pid & 0xff]));
  }

  sendFrame(headerByte, body) {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    const rem = encodeVarInt(body.length);
    const frame = new Uint8Array(1 + rem.length + body.length);
    frame[0] = headerByte;
    frame.set(rem, 1);
    frame.set(body, 1 + rem.length);
    this.ws.send(frame);
  }

  parsePackets() {
    while (this.rxBuf.length >= 2) {
      let mult = 1;
      let remLen = 0;
      let idx = 1;
      let complete = false;
      while (idx < this.rxBuf.length) {
        const b = this.rxBuf[idx++];
        remLen += (b & 0x7f) * mult;
        if ((b & 0x80) === 0) {
          complete = true;
          break;
        }
        mult *= 128;
        if (idx > 4) break;
      }
      if (!complete || this.rxBuf.length < idx + remLen) return;

      const pktType = this.rxBuf[0] >> 4;
      const flags = this.rxBuf[0] & 0x0f;
      const body = this.rxBuf.slice(idx, idx + remLen);
      this.rxBuf = this.rxBuf.slice(idx + remLen);

      this.handlePacket(pktType, flags, body);
    }
  }

  handlePacket(type, flags, body) {
    switch (type) {
      case 2: // CONNACK
        if (body[1] === 0) {
          this.reconnectDelay = 400;
          this.onStatus("connected");
          this.startPing();
          this.sendSubscribeMany([...this.subs.keys()]);
        }
        break;
      case 3: { // PUBLISH
        const qos = (flags >> 1) & 0x03;
        const topicLen = (body[0] << 8) | body[1];
        let pos = 2;
        const topic = this.dec.decode(body.slice(pos, pos + topicLen));
        pos += topicLen;
        if (qos > 0) {
          const pid = (body[pos] << 8) | body[pos + 1];
          pos += 2;
          if (qos === 1) this.sendPuback(pid);
        }
        const payload = this.dec.decode(body.slice(pos));
        this.dispatch(topic, payload);
        break;
      }
      case 13: // PINGRESP
        break;
    }
  }

  dispatch(topic, rawPayload) {
    let parsed = rawPayload;
    try {
      parsed = JSON.parse(rawPayload);
    } catch {
      // keep raw string
    }
    for (const [filter, handlers] of this.subs.entries()) {
      if (topicMatches(filter, topic)) {
        for (const h of handlers) h(topic, parsed, rawPayload);
      }
    }
  }

  startPing() {
    this.stopPing();
    this.pingTimer = setInterval(() => {
      if (this.ws && this.ws.readyState === WebSocket.OPEN) {
        this.ws.send(new Uint8Array([0xc0, 0x00]));
      }
    }, Math.max(10, this.keepAlive - 5) * 1000);
  }

  stopPing() {
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
  }

  nextPid() {
    this.packetId = (this.packetId % 65535) + 1;
    return this.packetId;
  }
}

export function topicMatches(filter, topic) {
  if (filter === topic) return true;
  const fParts = filter.split("/");
  const tParts = topic.split("/");
  for (let i = 0; i < fParts.length; i++) {
    if (fParts[i] === "#") return true;
    if (i >= tParts.length) return false;
    if (fParts[i] !== "+" && fParts[i] !== tParts[i]) return false;
  }
  return fParts.length === tParts.length;
}

function encodeVarInt(n) {
  const bytes = [];
  do {
    let d = n % 128;
    n = Math.floor(n / 128);
    if (n > 0) d |= 0x80;
    bytes.push(d);
  } while (n > 0);
  return new Uint8Array(bytes);
}

function concat(a, b) {
  const out = new Uint8Array(a.length + b.length);
  out.set(a, 0);
  out.set(b, a.length);
  return out;
}
