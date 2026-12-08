import { randomUUID } from 'node:crypto';
import { mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';

const ID = /^[A-Za-z0-9_-]{8,64}$/;
const fail = (error, status = 400) => ({ error, status });
const text = (value, max) => String(value || '').replace(/[\u0000-\u0008\u000b-\u001f\u007f]/g, '').trim().slice(0, max);

// Authentication comes from ChatModeration. Nothing in this module trusts a
// client-supplied role. Media is one-way, opt-in, live-only, and never recorded.
export class SiteOwner {
  constructor({ file = '', auth, online, role, send, clock = Date.now } = {}) {
    Object.assign(this, { file, auth, online, role, send, clock });
    this.bans = new Map();
    this.shares = new Map();
    this.rates = new Map();
    this.loadError = '';
    if (file) try {
      const saved = JSON.parse(readFileSync(file, 'utf8'));
      if (saved.version !== 1 || !Array.isArray(saved.bans)) throw new Error('Invalid owner state');
      for (const ban of saved.bans) if (ID.test(ban.id) && typeof ban.reason === 'string') {
        this.bans.set(ban.id, { id: ban.id, name: text(ban.name, 24), reason: text(ban.reason, 400), at: Number(ban.at) || 0 });
      }
    } catch (error) {
      if (error.code !== 'ENOENT') this.loadError = 'Owner storage could not be read. Restore the saved owner state before changing bans.';
    }
  }

  owner(token, id) { const session = this.auth(token, id); return session?.role === 'owner' ? session : null; }
  stateFor(id) { const ban = this.bans.get(id); return { banned: !!ban, reason: ban?.reason || '' }; }
  isBanned(id) { return this.bans.has(id); }
  save() {
    if (this.loadError) return false;
    if (!this.file) return true;
    try {
      mkdirSync(dirname(this.file), { recursive: true });
      const temp = `${this.file}.${process.pid}.tmp`;
      writeFileSync(temp, JSON.stringify({ version: 1, bans: [...this.bans.values()] }), { mode: 0o600 });
      renameSync(temp, this.file);
      return true;
    } catch { return false; }
  }
  limit(key, count = 90, span = 10000) {
    const now = this.clock(), recent = (this.rates.get(key) || []).filter(t => now - t < span);
    if (recent.length >= count) return false;
    recent.push(now); this.rates.set(key, recent); return true;
  }
  list(token, id) {
    if (!this.owner(token, id)) return fail('Owner login required.', 403);
    this.sweep();
    return { users: this.online().map(user => ({ id: user.id, name: user.name, role: user.role || '', ...this.stateFor(user.id) })),
      bans: [...this.bans.values()], storageError: this.loadError,
      shares: [...this.shares.values()].filter(s => s.ownerToken === token).map(s => ({ requestId: s.id, targetId: s.targetId, kinds: s.kinds, phase: s.phase, expires: s.expires })) };
  }
  action(token, id, data) {
    const session = this.owner(token, id);
    if (!session) return fail('Owner login required.', 403);
    this.sweep();
    if (!this.limit(`owner:${token}`)) return fail('Please slow down.', 429);
    const action = String(data.action || ''), targetId = String(data.targetId || '');
    const users = this.online(), target = users.find(u => u.id === targetId);
    if (action === 'broadcast') {
      const message = text(data.text, 800);
      if (!message) return fail('Enter a message.');
      if (targetId && !target) return fail('That visitor is offline.', 404);
      if (!this.limit(`broadcast:${token}`, 3, 5000)) return fail('Wait a moment before another broadcast.', 429);
      const packet = { type: 'site_broadcast', messageId: randomUUID(), text: message, from: 'Website owner', private: !!targetId, time: this.clock() };
      const recipients = targetId ? [target] : users.filter(u => !this.isBanned(u.id));
      recipients.forEach(u => this.send(u.id, packet));
      return { delivered: recipients.length };
    }
    if (action === 'ban' || action === 'unban') {
      if (!ID.test(targetId)) return fail('Select a visitor.');
      if (targetId === id || this.role(targetId) === 'owner') return fail('An owner cannot be banned.', 403);
      if (this.loadError) return fail(this.loadError, 503);
      const previous = this.bans.get(targetId);
      if (action === 'ban') {
        const reason = text(data.reason, 400);
        if (!reason) return fail('Enter a ban reason.');
        this.bans.set(targetId, { id: targetId, name: text(target?.name || data.name || previous?.name || 'Guest', 24), reason, at: this.clock() });
      } else this.bans.delete(targetId);
      if (!this.save()) {
        if (previous) this.bans.set(targetId, previous); else this.bans.delete(targetId);
        return fail('Could not save the ban. Check the server storage.', 500);
      }
      this.send(targetId, { type: 'site_access', ...this.stateFor(targetId) });
      if (action === 'ban') this.endForUser(targetId, 'Sharing ended because website access changed.');
      return { access: this.stateFor(targetId) };
    }
    if (action === 'request_share') {
      if (!target || targetId === id) return fail('Select another online visitor.', 404);
      if (this.isBanned(targetId)) return fail('This visitor is banned.', 403);
      const kinds = { video: data.video === true, audio: data.audio === true };
      if (!kinds.video && !kinds.audio) return fail('Choose camera, microphone, or both.');
      if ([...this.shares.values()].some(s => s.ownerId === id || s.targetId === targetId)) return fail('End the current sharing request first.', 409);
      if (!this.limit(`request:${targetId}`, 2, 60000)) return fail('Wait before requesting this visitor again.', 429);
      const share = { id: randomUUID(), ownerId: id, ownerToken: token, targetId, kinds, phase: 'pending', connection: null, expires: this.clock() + 90000 };
      this.shares.set(share.id, share);
      this.send(targetId, { type: 'site_share_request', requestId: share.id, kinds, from: 'Website owner', expires: share.expires });
      this.send(id, { type: 'site_share_status', requestId: share.id, targetId, phase: 'pending', kinds });
      return { requestId: share.id, expires: share.expires };
    }
    const share = this.shares.get(String(data.requestId || ''));
    if (!share || share.ownerToken !== token || share.ownerId !== id) return fail('Sharing request ended.', 404);
    if (action === 'stop_share') { this.end(share, 'The owner ended sharing.'); return {}; }
    if (action === 'share_signal') {
      if (share.phase !== 'accepted') return fail('The visitor has not started sharing.', 409);
      const signal = this.signal(data.signal, 'owner');
      if (!signal) return fail('Invalid media signal.');
      this.send(share.targetId, { type: 'site_share_signal', requestId: share.id, signal }, share.connection);
      return {};
    }
    return fail('Unknown owner action.');
  }
  // Called only for the actual WebSocket connection that sent this packet.
  visitor(id, connection, packet) {
    this.sweep();
    const share = this.shares.get(String(packet.requestId || ''));
    if (!share || share.targetId !== id || this.isBanned(id)) return false;
    if (!this.limit(`visitor:${share.id}`)) return false;
    if (packet.action === 'decline' && share.phase === 'pending') { this.end(share, 'The visitor declined.'); return true; }
    if (packet.action === 'accept' && share.phase === 'pending') {
      share.phase = 'accepted'; share.connection = connection; share.expires = this.clock() + 30 * 60000;
      this.send(id, { type: 'site_share_claimed', requestId: share.id }, null, connection);
      this.send(share.ownerId, { type: 'site_share_status', requestId: share.id, targetId: id, phase: 'accepted', kinds: share.kinds });
      return true;
    }
    if (share.connection !== connection) return false;
    if (packet.action === 'stop') { this.end(share, 'The visitor stopped sharing.'); return true; }
    if (packet.action === 'signal' && share.phase === 'accepted') {
      const signal = this.signal(packet.signal, 'visitor');
      if (!signal) return false;
      this.send(share.ownerId, { type: 'site_share_signal', requestId: share.id, signal, targetId: id, kinds: share.kinds });
      return true;
    }
    return false;
  }
  signal(signal, side) {
    if (!signal || typeof signal !== 'object') return null;
    if (signal.type === (side === 'visitor' ? 'offer' : 'answer') && typeof signal.sdp === 'string' && signal.sdp.length < 100000) return { type: signal.type, sdp: signal.sdp };
    if (signal.type === 'candidate' && signal.candidate && typeof signal.candidate.candidate === 'string' && signal.candidate.candidate.length < 4096) {
      const c = signal.candidate;
      return { type: 'candidate', candidate: { candidate: c.candidate, sdpMid: typeof c.sdpMid === 'string' ? c.sdpMid.slice(0, 100) : null, sdpMLineIndex: Number.isInteger(c.sdpMLineIndex) ? c.sdpMLineIndex : null, usernameFragment: typeof c.usernameFragment === 'string' ? c.usernameFragment.slice(0, 256) : undefined } };
    }
    return null;
  }
  end(share, reason) {
    if (!this.shares.delete(share.id)) return;
    const packet = { type: 'site_share_end', requestId: share.id, reason };
    this.send(share.ownerId, packet); this.send(share.targetId, packet);
    this.rates.delete(`visitor:${share.id}`);
  }
  endForUser(id, reason = 'Sharing ended because the connection closed.') { for (const s of [...this.shares.values()]) if (s.targetId === id || s.ownerId === id) this.end(s, reason); }
  disconnect(id, connection, lastConnection) { for (const s of [...this.shares.values()]) if (s.connection === connection || (lastConnection && s.ownerId === id)) this.end(s, 'Sharing ended because the connection closed.'); }
  logout(token) { for (const s of [...this.shares.values()]) if (s.ownerToken === token) this.end(s, 'Owner session ended.'); }
  sweep() {
    const now = this.clock();
    for (const s of [...this.shares.values()]) if (s.expires <= now || !this.owner(s.ownerToken, s.ownerId)) this.end(s, 'Sharing request or owner session expired.');
    for (const [key, times] of this.rates) if (!times.length || now - times[times.length - 1] > 60000) this.rates.delete(key);
  }
}
