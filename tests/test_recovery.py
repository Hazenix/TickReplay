from test_book import book, check, delta, snapshot, remove

gap = '1001\t1\t1\tdelta\t{"e":"depthUpdate","E":902,"s":"BTCUSDT","U":106,"u":107,"b":[],"a":[]}'
next_delta = '1002\t1\t2\tdelta\t{"e":"depthUpdate","E":903,"s":"BTCUSDT","U":108,"u":111,"b":[["99","6"]],"a":[]}'
next_snapshot = '1003\t1\t2\tsnapshot\t{"lastUpdateId":110,"bids":[["99","5"]],"asks":[["102","3"]]}'
seven = [delta, snapshot, delta, remove, gap, next_delta, next_snapshot]

if __name__ == "__main__":
    views = book(seven)
    for view, (valid, version, last, best) in zip(views, [
        (False, 0, 0, []), (True, 1, 101, [[100, 7]]), (True, 1, 101, [[100, 7]]),
        (True, 2, 103, [[99, 4]]), (False, 2, 103, []), (False, 2, 103, []),
        (True, 3, 111, [[99, 6]]),
    ]):
        check(view, valid=valid, version=version, L=last)
        assert view["bids"][:1] == best, (view["record"], best, view["bids"])
    history = dict(first=104, last=105, record=5, receive_ms=1001, last_trusted_record=4, L=103)
    check(views[4], reason="gap", sync_round=2, gaps=[dict(history, recovered_record=0)])
    check(views[6], gap_count=1, gaps=[dict(history, recovered_record=7)], last_trusted_record=7)

    malformed = '1004\t1\t1\tdelta\tbad'
    late = book(seven + [snapshot, delta, malformed, malformed.replace('\t1\tdelta', '\t2\tdelta')])
    for view in late[7:10]:
        check(view, valid=True, L=111, version=3, disposition="stale", sync_round=2)
    check(late[-1], valid=False, L=111, version=3, disposition="invalid", sync_round=3)
    controls = ['1004\t1\t2\tcontrol\tping', '1005\t1\t2\tdisconnect\tDNS timeout',
                '1006\t2\t1\tconnect\t{}', next_snapshot, delta.replace('\t1\t1', '\t2\t1'),
                snapshot.replace('\t1\t1', '\t2\t1')]
    live, lost, new, old, waiting, ready = book(seven + controls)[-6:]
    check(live, valid=True, disposition="control", L=111)
    check(lost, valid=False, disposition="disconnect", reason="DNS timeout", sync_round=3)
    check(new, valid=False, disposition="connect", active_connection=2, sync_round=1)
    check(old, valid=False, disposition="stale")
    check(waiting, valid=False, disposition="waiting_snapshot")
    check(ready, valid=True, L=101, version=4)

    conflict = delta.replace('"7"', '"8"')
    changed = book([delta, snapshot, delta, conflict])[-1]
    check(changed, valid=False, disposition="conflict", conflict_record=1, record=4, sync_round=2, L=101)
    old = snapshot.replace(':100,', ':97,')
    retried = book([delta, old, snapshot])
    check(retried[1], valid=False, version=0, disposition="old_snapshot", sync_round=1)
    check(retried[2], valid=True, version=1, L=101)
    check(book([delta, gap, snapshot])[-1], valid=False, version=0, L=0, disposition="gap")
    check(book([delta, remove, snapshot])[-1], valid=True, version=1, L=103)
    check(book([delta] * 1025)[-1], valid=False, version=0, sync_round=2, disposition="cache_overflow")
