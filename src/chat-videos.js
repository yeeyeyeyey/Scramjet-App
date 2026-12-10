import { randomBytes, timingSafeEqual } from 'node:crypto';
import { mkdirSync, readFileSync, writeFileSync, renameSync, unlinkSync, existsSync, createReadStream } from 'node:fs';
import { join } from 'node:path';

const TYPES = new Set(['video/mp4', 'video/webm', 'video/quicktime']);
const ID = /^[a-f0-9]{32}$/;
const KEY = /^[A-Za-z0-9_-]{32,64}$/;
const failure = (message, status) => Object.assign(new Error(message), { status });
const equal = (a, b) => typeof a === 'string' && typeof b === 'string' && KEY.test(b) && a.length === b.length && timingSafeEqual(Buffer.from(a), Buffer.from(b));

export class ChatVideos {
  constructor({ directory, maxBytes = 20 * 1024 * 1024, maxStorage = 256 * 1024 * 1024, maxPersonal = 60 * 1024 * 1024, clock = Date.now } = {}) {
    Object.assign(this, { directory, maxBytes, clock });
    this.records = new Map(); this.maxStorage = maxStorage; this.maxPersonal = maxPersonal;
    mkdirSync(directory, { recursive: true, mode: 0o700 });
    this.index = join(directory, 'videos.json');
    try {
      const rows = JSON.parse(readFileSync(this.index, 'utf8'));
      if (!Array.isArray(rows)) throw Error('Invalid video index');
      for (const row of rows) if (ID.test(row.id) && KEY.test(row.key) && TYPES.has(row.type) && row.size > 0 && row.size <= maxBytes && existsSync(this.path(row.id))) this.records.set(row.id, row);
    } catch (error) { if (error.code !== 'ENOENT') throw Error('Could not read saved chat videos. Restore the video index before restarting.'); }
    this.cleanup();
  }
  path(id) { return join(this.directory, `${id}.bin`); }
  save() { const tmp = `${this.index}.${process.pid}.tmp`; writeFileSync(tmp, JSON.stringify([...this.records.values()]), { mode: 0o600 }); renameSync(tmp, this.index); }
  cleanup() {
    let changed = false;
    for (const [id, row] of this.records) if (row.expires <= this.clock()) {
      try { unlinkSync(this.path(id)); } catch (e) { if (e.code !== 'ENOENT') continue; }
      this.records.delete(id); changed = true;
    }
    if (changed) this.save();
  }
  upload(ownerId, name, type, body) {
    this.cleanup(); type = String(type || '').toLowerCase();
    if (!TYPES.has(type)) throw failure('Choose an MP4, WebM, or MOV video.', 415);
    if (!Buffer.isBuffer(body) || body.length < 12 || body.length > this.maxBytes) throw failure(`Videos must be between 12 bytes and ${Math.round(this.maxBytes/1024/1024)} MB.`, 413);
    const webm = body.subarray(0, 4).equals(Buffer.from([0x1a, 0x45, 0xdf, 0xa3]));
    const mp4 = ['ftyp', 'moov', 'mdat', 'wide'].includes(body.toString('ascii', 4, 8));
    if (type === 'video/webm' ? !webm : !mp4) throw failure('That file does not match its video format.', 415);
    let total = 0, personal = 0;
    for (const row of this.records.values()) { total += row.size; if (row.ownerId === ownerId) personal += row.size; }
    if (this.records.size >= 400 || total + body.length > this.maxStorage) throw failure('Video storage is full. Try again later.', 507);
    if (personal + body.length > this.maxPersonal) throw failure('This profile has reached its video storage limit. Try again later.', 429);
    const id = randomBytes(16).toString('hex');
    const row = { id, key: randomBytes(24).toString('base64url'), ownerId, name: String(name || 'video').replace(/[\\/:*?"<>|\u0000-\u001f\u007f]/g, '_').slice(0, 100),
      type, size: body.length, claimed: false, expires: this.clock() + 10 * 60000 };
    try { writeFileSync(this.path(id), body, { mode: 0o600, flag: 'wx' }); this.records.set(id, row); this.save(); }
    catch (error) { this.records.delete(id); try { unlinkSync(this.path(id)); } catch {} throw failure('The server could not save this video.', 503); }
    return this.attachment(row);
  }
  attachment(row) { return { name: row.name, type: row.type, size: row.size, data: '', video: { id: row.id, key: row.key, expires: row.expires } }; }
  claim(raw, ownerId) {
    const ref = raw?.video; if (!ref || !ID.test(ref.id || '')) return null;
    const row = this.records.get(ref.id);
    if (!row || row.ownerId !== ownerId || row.expires <= this.clock() || !equal(row.key, ref.key) || !existsSync(this.path(row.id))) return null;
    if (!row.claimed) {
      const old = { ...row }; row.claimed = true; row.expires = this.clock() + 24 * 60 * 60 * 1000;
      try { this.save(); } catch { Object.assign(row, old); return null; }
    }
    return this.attachment(row);
  }
  get(id, key) {
    if (!ID.test(id || '') || !KEY.test(key || '')) return null;
    const row = this.records.get(id);
    return row && row.expires > this.clock() && equal(row.key, key) && existsSync(this.path(id)) ? row : null;
  }
  remove(id, ownerId) {
    const row=this.records.get(id);if(!row||row.ownerId!==ownerId)return false;
    this.records.delete(id);try{this.save();}catch{this.records.set(id,row);return false;}
    try{unlinkSync(this.path(id));}catch{}
    return true;
  }
  range(row, header) {
    if (!header) return { start: 0, end: row.size - 1, partial: false };
    const m = /^bytes=(\d*)-(\d*)$/.exec(String(header));
    if (!m || !m[1] && !m[2]) return null;
    let start = m[1] ? Number(m[1]) : Math.max(0, row.size - Number(m[2]));
    let end = m[1] && m[2] ? Number(m[2]) : row.size - 1;
    if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start < 0 || start >= row.size || end < start || !m[1] && Number(m[2]) === 0) return null;
    end = Math.min(end, row.size - 1); return { start, end, partial: true };
  }
  stream(id, range) { return createReadStream(this.path(id), { start: range.start, end: range.end }); }
}
