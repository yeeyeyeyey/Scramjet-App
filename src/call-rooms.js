import { randomBytes } from 'node:crypto';

const ID = /^[A-Za-z0-9_-]{8,80}$/;
const token = () => randomBytes(24).toString('base64url');

// Rooms authorize membership and signaling. Actual media goes directly between
// consenting participants using WebRTC; this server never receives or records it.
export class CallRooms {
  constructor({ send, sockets, profile, restricted, clock = Date.now, maxMembers = 8 }) {
    Object.assign(this, { send, sockets, profile, restricted, clock, maxMembers });
    this.rooms = new Map(); this.occupied = new Map(); this.rates = new Map();
  }
  snapshot(room) {
    return { type: 'call_room_state', roomId: room.id, mode: room.mode, maxMembers: this.maxMembers,
      members: [...room.members.values()].map(m => ({ ...this.profile(m.id), ...m.media, joined: m.joined })),
      pending: [...room.pending.values()].map(i => ({ id: i.id, ...this.profile(i.id), expires: i.expires })) };
  }
  state(room) { const data = this.snapshot(room); for (const m of room.members.values()) this.send(m.connection, data); }
  notice(connection, message, roomId = '', fatal = false) { this.send(connection, { type: 'call_room_error', roomId, message, fatal }); }
  limit(connection, action) {
    const now = this.clock(), hit = this.rates.get(connection) || { count: 0, invites: 0, start: now };
    if (now - hit.start >= 10000) Object.assign(hit, { count: 0, invites: 0, start: now });
    hit.count++; if (action === 'invite' || action === 'start') hit.invites++;
    this.rates.set(connection, hit); return hit.count <= 220 && hit.invites <= 8;
  }
  invitation(room, from, to) {
    const invite = { id: to, from, token: token(), expires: this.clock() + 35000 };
    room.pending.set(to, invite);
    const packet = { type: 'call_room_invite', roomId: room.id, mode: room.mode, inviter: this.profile(from), token: invite.token,
      expires: invite.expires, members: [...room.members.keys()].map(id => this.profile(id)), maxMembers: this.maxMembers };
    this.sockets(to).forEach(connection => this.send(connection, packet));
  }
  handle(id, connection, packet) {
    if (!packet || !this.limit(connection, packet.action)) return;
    const action = String(packet.action || ''), roomId = String(packet.roomId || '');
    if (action !== 'leave' && action !== 'decline' && this.restricted(id)) { this.notice(connection, 'Calling is unavailable for this profile.', roomId, true); return; }
    this.sweep();
    if (action === 'start') {
      if (!ID.test(roomId) || !['audio', 'video'].includes(packet.mode)) return;
      const existing = this.rooms.get(roomId);
      if (existing?.members.get(id)?.connection === connection) { this.send(connection, this.snapshot(existing)); return; }
      if (existing || this.occupied.has(id)) { this.notice(connection, 'You are already in a call.', roomId, true); return; }
      const to = String(packet.to || '');
      if (to === id || !ID.test(to) || !this.sockets(to).length || this.restricted(to)) { this.notice(connection, 'That person is unavailable.', roomId, true); return; }
      if (this.occupied.has(to)) { this.notice(connection, 'That person is already in a call.', roomId, true); return; }
      if (this.rooms.size >= 150) { this.notice(connection, 'Calling is busy. Try again shortly.', roomId, true); return; }
      const room = { id: roomId, mode: packet.mode, created: this.clock(), members: new Map(), pending: new Map() };
      room.members.set(id, { id, connection, joined: this.clock(), media: { microphone: true, camera: packet.mode === 'video', sharing: false } });
      this.rooms.set(roomId, room); this.occupied.set(id, roomId);
      this.invitation(room, id, to); this.state(room); return;
    }
    const room = this.rooms.get(roomId); if (!room) {
      if (!['leave', 'decline', 'signal'].includes(action)) this.notice(connection, 'This call has ended.', roomId, true);
      return;
    }
    if (action === 'accept' || action === 'decline') {
      const invite = room.pending.get(id);
      if (!invite || packet.token !== invite.token || invite.expires <= this.clock()) { this.notice(connection, 'This invitation expired.', roomId, true); return; }
      if (action === 'decline') {
        room.pending.delete(id); this.sockets(id).forEach(ws => this.send(ws, { type: 'call_room_end', roomId, reason: 'Invitation declined.' }));
        this.memberNotice(room, `${this.profile(id).name} declined the invitation.`); this.afterChange(room, 'Call declined.'); return;
      }
      if (this.occupied.has(id) || room.members.size >= this.maxMembers) { this.notice(connection, 'You cannot join this call right now.', roomId, true); return; }
      room.pending.delete(id); this.occupied.set(id, roomId);
      room.members.set(id, { id, connection, joined: this.clock(), media: { microphone: true, camera: room.mode === 'video', sharing: false } });
      // One tab accepts; the other tabs stop ringing without acquiring devices.
      this.sockets(id).filter(ws => ws !== connection).forEach(ws => this.send(ws, { type: 'call_room_end', roomId, reason: 'Answered in another tab.' }));
      for (const other of this.rooms.values()) if (other !== room && other.pending.delete(id)) this.afterChange(other, 'This person joined another call.');
      this.state(room); return;
    }
    const member = room.members.get(id);
    if (!member || member.connection !== connection) return;
    if (action === 'leave') { this.leave(room, id, 'Left the call.'); return; }
    if (action === 'invite') {
      const to = String(packet.to || '');
      if (room.members.size < 2) { this.notice(connection, 'Wait for the other person to join first.', roomId); return; }
      if (room.members.size + room.pending.size >= this.maxMembers) { this.notice(connection, `Calls support up to ${this.maxMembers} people.`, roomId); return; }
      if (!ID.test(to) || room.members.has(to) || room.pending.has(to) || this.occupied.has(to) || !this.sockets(to).length || this.restricted(to)) {
        this.notice(connection, 'That person is unavailable or already invited.', roomId); return;
      }
      this.invitation(room, id, to); this.state(room); return;
    }
    if (action === 'media') {
      member.media = { microphone: packet.microphone === true, camera: packet.camera === true, sharing: packet.sharing === true };
      this.state(room); return;
    }
    if (action === 'signal') {
      const target = room.members.get(String(packet.to || '')); if (!target || target.id === id) return;
      const signal = this.cleanSignal(packet.signal); if (!signal) return;
      this.send(target.connection, { type: 'call_room_signal', roomId, from: id, signal });
    }
  }
  cleanSignal(s) {
    if (!s || typeof s !== 'object') return null;
    if (s.type === 'offer' || s.type === 'answer') return typeof s.sdp === 'string' && s.sdp.length > 0 && s.sdp.length < 100000 ? { type: s.type, sdp: s.sdp } : null;
    if (s.type === 'renegotiate') return { type: s.type };
    if (s.type === 'ice' && Array.isArray(s.candidates) && s.candidates.length <= 24) {
      const candidates = s.candidates.filter(c => c && typeof c.candidate === 'string' && c.candidate.length < 4096).map(c => ({ candidate: c.candidate,
        sdpMid: typeof c.sdpMid === 'string' ? c.sdpMid.slice(0, 100) : null, sdpMLineIndex: Number.isInteger(c.sdpMLineIndex) ? c.sdpMLineIndex : null }));
      return { type: 'ice', candidates };
    }
    return null;
  }
  memberNotice(room, message) { for (const m of room.members.values()) this.send(m.connection, { type: 'call_room_notice', roomId: room.id, message }); }
  leave(room, id, reason) {
    const member = room.members.get(id); if (!member) return;
    room.members.delete(id); this.occupied.delete(id);
    this.send(member.connection, { type: 'call_room_end', roomId: room.id, reason });
    this.afterChange(room, 'The other person left the call.');
  }
  afterChange(room, reason) {
    if (!room.members.size || room.members.size === 1 && !room.pending.size) this.end(room, reason);
    else this.state(room);
  }
  end(room, reason) {
    if (!this.rooms.delete(room.id)) return;
    for (const m of room.members.values()) { this.occupied.delete(m.id); this.send(m.connection, { type: 'call_room_end', roomId: room.id, reason }); }
    for (const invite of room.pending.values()) this.sockets(invite.id).forEach(ws => this.send(ws, { type: 'call_room_end', roomId: room.id, reason: 'Invitation canceled.' }));
  }
  disconnect(id, connection) {
    this.rates.delete(connection);
    for (const room of [...this.rooms.values()]) if (room.members.get(id)?.connection === connection) this.leave(room, id, 'Call connection closed.');
  }
  removeUser(id, reason = 'Calling is unavailable for this profile.') {
    for (const room of [...this.rooms.values()]) {
      if (room.members.has(id)) this.leave(room, id, reason);
      if (this.rooms.has(room.id) && room.pending.delete(id)) this.afterChange(room, reason);
    }
  }
  sweep() {
    const now = this.clock();
    for (const room of [...this.rooms.values()]) {
      let changed = false;
      for (const invite of room.pending.values()) if (invite.expires <= now) {
        room.pending.delete(invite.id); changed = true;
        this.sockets(invite.id).forEach(ws => this.send(ws, { type: 'call_room_end', roomId: room.id, reason: 'Missed call.' }));
      }
      if (changed) this.afterChange(room, 'No answer.');
      if (this.rooms.has(room.id) && now - room.created > 6 * 60 * 60 * 1000) this.end(room, 'The call session expired.');
    }
  }
}
