#!/usr/bin/env python3
# Scan a chronicle records.log; report (and with --apply trim) a torn tail.
# A damaged record that whole records follow is no torn tail. chronicle refuses to
# open such a log, and this tool then cuts nothing, says where they are and exits 1.
# Framing per record: REC\0 | ver(1) | flags(1) | id(8) | seq(8) | branch(8)
#   | ts(8) | type_len(2) | type | enc(1) | payload_len(4) | payload
#   | cb_count(2) | cb*8 | lt_count(2) | lt*8 | crc32(payload)(4)
import mmap, os, shutil, struct, sys, zlib
path = sys.argv[1]; apply = '--apply' in sys.argv
f = open(path, 'rb'); data_size = f.seek(0, 2); f.seek(0)
def fits(n):
    at = f.tell()
    if n > data_size - at: raise EOFError(f'short read: wanted {n} got {data_size - at} at {at}')
def need(n):
    fits(n)
    return f.read(n)
def read_record():
    start = f.tell()
    magic = need(4)
    if magic != b'REC\0': raise ValueError(f'bad magic at {start}: {magic!r}')
    ver = need(1)[0]
    if ver != 1: raise ValueError(f'bad version {ver} at {start}')
    need(1)  # flags
    rid, seq, br, ts = struct.unpack('<QQQq', need(32))
    tlen = struct.unpack('<H', need(2))[0]; rtype = need(tlen)
    need(1)  # encoding
    # A payload can be up to 4 GB, and so can a torn length: only its checksum is needed, so it is read in pieces.
    left = struct.unpack('<I', need(4))[0]; fits(left); payload_crc = 0
    while left:
        piece = need(min(left, 1 << 20)); left -= len(piece)
        payload_crc = zlib.crc32(piece, payload_crc)
    cbc = struct.unpack('<H', need(2))[0]; need(8*cbc)
    ltc = struct.unpack('<H', need(2))[0]; need(8*ltc)
    crc = struct.unpack('<I', need(4))[0]
    if crc != payload_crc: raise ValueError(f'crc mismatch for record {rid} at {start}')
    return rid, ts
def whole_record_after(bad, max_id):
    # As chronicle's open looks for one: a record counts only if its id is above every id before the damage.
    with mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as log:
        at = log.find(b'REC\0', bad + 1)
        while at != -1:
            f.seek(at)
            try:
                if read_record()[0] > max_id: return at
            except (EOFError, ValueError):
                pass
            at = log.find(b'REC\0', at + 1)
    return None
good = 0; count = 0; max_id = 0; last_ts = 0; follows = None
try:
    while f.tell() < data_size:
        rid, last = read_record()
        good = f.tell(); count += 1; max_id = max(max_id, rid); last_ts = last
except (EOFError, ValueError) as e:
    print(f'STOPPED: {e}')
    follows = whole_record_after(good, max_id)
print(f'file size:   {data_size}')
print(f'good bytes:  {good}')
if follows is None: print(f'trailing junk: {data_size - good}')
print(f'records: {count}, max_id: {max_id}, last_ts: {last_ts}')
f.close()
if follows is not None:
    print(f'NOT A TORN TAIL: a whole record follows at {follows}. Nothing was cut: a cut at {good} would drop it and all after it.')
    sys.exit(1)
if apply and good < data_size:
    junk, n = path + '.tail-junk', 1  # what an earlier run cut off stays
    while os.path.exists(junk): n += 1; junk = f'{path}.tail-junk.{n}'
    with open(junk, 'xb') as out, open(path, 'rb') as src:
        src.seek(good); shutil.copyfileobj(src, out)
        out.flush(); os.fsync(out.fileno())  # on the disk before the log is cut
    with open(path, 'r+b') as t:
        if os.path.getsize(junk) != data_size - good or t.seek(0, 2) != data_size:
            sys.exit(f'{path} changed while this ran, so nothing was cut. Stop its host first.')
        t.truncate(good)
    print(f'TRUNCATED to {good}; junk saved to {junk}')
elif apply:
    print('nothing to trim')
