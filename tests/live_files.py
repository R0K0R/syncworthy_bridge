#!/usr/bin/env python3
"""Live test of the working-tree sync (PROTOCOL.md 6.1: upload, base, merge, held, conflict)
against a RUNNING Syncworthy server, with a second Yjs client playing a browser.

  SYNCWORTHY_URL=http://127.0.0.1:18433        # a server on a scratch copy of a project
  SYNCWORTHY_PROJECT=/path/to/that/project     # its directory, to check the files on disk
  SYNCWORTHY_BRIDGE=target/debug/syncworthy_bridge
  python3 tests/live_files.py                  # with pycrdt and websockets (the server's Python)

It creates files below `content/livetest/` of the project and deletes them again.
"""
import asyncio, base64, hashlib, json, os, shutil, sys, tempfile, time, urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import integration as I  # noqa: E402

URL = os.environ["SYNCWORTHY_URL"]
PORT = int(URL.rsplit(":", 1)[1])
PROJ = os.environ["SYNCWORTHY_PROJECT"]
D = "content/livetest"


def sha1(b):
    return hashlib.sha1(b if isinstance(b, bytes) else b.encode()).hexdigest()


def sha256(b):
    return hashlib.sha256(b).hexdigest()


def b64(b):
    return base64.b64encode(b).decode()


def ev(op, path, **kw):
    def f(m):
        return (m["t"] == "file_event" and m["op"] == op and m["path"] == path
                and all(m.get(k) == v for k, v in kw.items()))
    return f


def tree_paths(items=None, out=None):
    if out is None:
        out = set()
        items = json.loads(urllib.request.urlopen(URL + "/api/tree").read())["items"]
    for it in items:
        if it["is_dir"]:
            tree_paths(it["children"], out)
        else:
            out.add(it["path"])
    return out


def ok(n):
    print("PASS", n, flush=True)


async def main():
    tmp = tempfile.mkdtemp()
    mirror = os.path.join(tmp, "mirror")
    live = os.path.join(PROJ, D)
    shutil.rmtree(live, ignore_errors=True)
    em = I.Emacs({"server": URL, "mirror_dir": mirror, "poll_secs": 0.4})
    br = None
    try:
        await em.start()
        ready = await em.open()
        assert "upload" in em.hello["capabilities"], em.hello
        mp = lambda p: os.path.join(mirror, p)

        def write_mirror(p, data):
            os.makedirs(os.path.dirname(mp(p)), exist_ok=True)
            open(mp(p), "wb").write(data if isinstance(data, bytes) else data.encode())

        # ---- 1. upload a PNG
        png = b"\x89PNG\r\n\x1a\n" + bytes(range(256)) * 4 + b"\x00IEND"
        write_mirror(f"{D}/pic.png", png)
        em.send({"t": "file", "op": "create", "path": f"{D}/pic.png", "b64": b64(png)})
        m = await em.wait(ev("create", f"{D}/pic.png"), "png create event", 15)
        assert m["sha1"] == sha1(png), m
        assert sha256(open(os.path.join(live, "pic.png"), "rb").read()) == sha256(png), "bytes on the server"
        assert f"{D}/pic.png" in tree_paths(), "server lists the upload"
        ok("upload: png lands in the project with the right sha256, listed in /api/tree, create event with sha1")

        # ---- 2. no echo of our own upload / create
        txt0 = "line one\nline two\nline three\n"
        write_mirror(f"{D}/t.txt", txt0)
        em.send({"t": "file", "op": "create", "path": f"{D}/t.txt", "text": txt0})
        m = await em.wait(ev("create", f"{D}/t.txt"), "text create", 15)
        assert m["sha1"] == sha1(txt0)
        assert open(os.path.join(live, "t.txt")).read() == txt0
        n0 = len(em.log)
        await I.pump(em, 3.0)
        echoes = [m for m in em.log[n0:] if m["t"] == "file_event" and m["path"].startswith(D)]
        assert not echoes, echoes
        ok("create text; polling does not echo our own uploads")

        # ---- 3. change while a browser edits the same file: both edits survive
        br = I.Browser(PORT)
        r = await br.synced(f"{D}/t.txt")
        assert str(r.text) == txt0, str(r.text)
        # Emacs edits line two locally (unsent) ...
        local = "line one\nline TWO\nline three\n"
        write_mirror(f"{D}/t.txt", local)
        # ... the browser appends to line one (same hunk neighbourhood) and to the end
        I.tins(r.text, len("line one"), " (browser)")
        await asyncio.sleep(0.2)
        I.tins(r.text, len(str(r.text)), "browser tail\n")
        await I.until(lambda: open(os.path.join(live, "t.txt")).read() == "line one (browser)\nline two\nline three\nbrowser tail\n",
                      "the server saved both browser edits", 10)
        m = await em.wait(ev("change", f"{D}/t.txt", held=True), "held (no clobber)", 15)
        assert open(mp(f"{D}/t.txt")).read() == local, "the unsent local edit was overwritten"
        # Emacs now sends its text on the old base
        em.send({"t": "file", "op": "change", "path": f"{D}/t.txt", "text": local, "base": sha1(txt0)})
        m = await em.wait(lambda m: m["t"] == "file_event" and m["op"] == "change" and m["path"] == f"{D}/t.txt" and "held" not in m,
                          "merged change", 15)
        want = "line one (browser)\nline TWO\nline three\nbrowser tail\n"
        assert m["merged"] is True and m["sha1"] == sha1(want), (m, repr(str(r.text)), repr(open(mp(f"{D}/t.txt")).read()))
        await I.until(lambda: str(r.text) == want, "the other client sees both edits", 10)
        assert open(mp(f"{D}/t.txt")).read() == want, "merged text in the mirror"
        await I.until(lambda: open(os.path.join(live, "t.txt")).read() == want, "server file has both edits", 10)
        await I.pump(em, 2.5)
        assert open(mp(f"{D}/t.txt")).read() == want
        assert not [x for x in em.log if x["t"] == "error"], [x for x in em.log if x["t"] == "error"]
        ok("change with base while a browser edits: held, then merged on server, in the browser, in the mirror")

        # same line: Emacs prepends, browser appends to the very same line
        base2 = sha1(want)
        local2 = want.replace("line TWO", "[emacs] line TWO")
        write_mirror(f"{D}/t.txt", local2)
        I.tins(r.text, len("line one (browser)\nline TWO"), " [web]")
        await I.until(lambda: "[web]" in open(os.path.join(live, "t.txt")).read(), "the server saved the browser edit", 10)
        await em.wait(ev("change", f"{D}/t.txt", held=True), "held again", 15)
        em.send({"t": "file", "op": "change", "path": f"{D}/t.txt", "text": local2, "base": base2})
        m = await em.wait(lambda m: m["t"] == "file_event" and m["op"] == "change" and m["path"] == f"{D}/t.txt" and m.get("merged") is not None,
                          "same-line merge", 15)
        want2 = want.replace("line TWO", "[emacs] line TWO [web]")
        await I.until(lambda: str(r.text) == want2, "same-line merge in the browser", 10)
        assert m["merged"] is True and open(mp(f"{D}/t.txt")).read() == want2, (m, str(r.text))
        ok("same-line edits from both sides are both kept")

        # plain change on the current base (not merged) and unknown base
        local3 = want2 + "more\n"
        write_mirror(f"{D}/t.txt", local3)
        em.send({"t": "file", "op": "change", "path": f"{D}/t.txt", "text": local3, "base": sha1(want2)})
        m = await em.wait(lambda m: m["t"] == "file_event" and m["op"] == "change" and m["path"] == f"{D}/t.txt" and m["sha1"] == sha1(local3),
                          "plain change", 15)
        assert m["merged"] is False
        em.send({"t": "file", "op": "change", "path": f"{D}/t.txt", "text": "x\n", "base": sha1("never seen")})
        e = await em.wait(lambda m: m["t"] == "error" and m["path"] == f"{D}/t.txt", "unknown base", 15)
        assert e["code"] == "conflict"
        await br.close()
        br = None
        ok("change on the current base is not merged; unknown base is a conflict")

        # ---- 4. binary conflict: the file changed on the server since Emacs's base
        await I.pump(em, 2.0)
        png2 = b"\x89PNG-server-version\x00" * 8
        png3 = b"\x89PNG-emacs-version\x00" * 8
        open(os.path.join(live, "pic.png"), "wb").write(png2)       # changed behind the bridge's back
        write_mirror(f"{D}/pic.png", png3)                          # Emacs saved something else
        await em.wait(ev("change", f"{D}/pic.png", held=True), "held binary", 15)
        assert open(mp(f"{D}/pic.png"), "rb").read() == png3
        em.send({"t": "file", "op": "change", "path": f"{D}/pic.png", "b64": b64(png3), "base": sha1(png)})
        e = await em.wait(lambda m: m["t"] == "error" and m["path"] == f"{D}/pic.png", "binary conflict", 15)
        assert e["code"] == "conflict"
        assert open(mp(f"{D}/pic.png"), "rb").read() == png3, "mirror untouched"
        assert open(os.path.join(live, "pic.png"), "rb").read() == png2, "server untouched"
        os.rename(mp(f"{D}/pic.png"), mp(f"{D}/pic.conflict.png"))
        m = await em.wait(ev("create", f"{D}/pic.png"), "remote version written back", 10)
        assert m["sha1"] == sha1(png2) and open(mp(f"{D}/pic.png"), "rb").read() == png2
        assert open(mp(f"{D}/pic.conflict.png"), "rb").read() == png3
        # with the right base the re-upload goes through
        em.send({"t": "file", "op": "change", "path": f"{D}/pic.png", "b64": b64(png3), "base": sha1(png2)})
        m = await em.wait(ev("change", f"{D}/pic.png", sha1=sha1(png3)), "binary re-upload", 15)
        assert open(os.path.join(live, "pic.png"), "rb").read() == png3
        ok("binary: conflict leaves mirror and server alone; moved-away copy gets the server version; matching base re-uploads")

        # ---- 5. delete with base
        gone = "to delete\n"
        write_mirror(f"{D}/d.txt", gone)
        em.send({"t": "file", "op": "create", "path": f"{D}/d.txt", "text": gone})
        await em.wait(ev("create", f"{D}/d.txt"), "d create", 15)
        os.unlink(mp(f"{D}/d.txt"))
        open(os.path.join(live, "d.txt"), "w").write(gone + "edited on the server\n")
        await I.until(lambda: os.path.exists(mp(f"{D}/d.txt")), "server edit mirrored", 10)   # remote write (mirror was gone)
        os.unlink(mp(f"{D}/d.txt"))
        em.send({"t": "file", "op": "delete", "path": f"{D}/d.txt", "base": sha1(gone)})
        e = await em.wait(lambda m: m["t"] == "error" and m["path"] == f"{D}/d.txt", "delete conflict", 15)
        assert e["code"] == "conflict"
        m = await em.wait(ev("create", f"{D}/d.txt"), "restored", 10)
        assert m["sha1"] == sha1(gone + "edited on the server\n")
        assert os.path.exists(os.path.join(live, "d.txt")) and os.path.exists(mp(f"{D}/d.txt"))
        os.unlink(mp(f"{D}/d.txt"))
        em.send({"t": "file", "op": "delete", "path": f"{D}/d.txt", "base": m["sha1"]})
        await em.wait(ev("delete", f"{D}/d.txt"), "delete with the matching base", 15)
        assert not os.path.exists(os.path.join(live, "d.txt"))
        ok("delete with base: mismatch is a conflict that restores the file, a match deletes")

        # ---- 6. remote delete while the local file changed is held
        write_mirror(f"{D}/h.txt", "h\n")
        em.send({"t": "file", "op": "create", "path": f"{D}/h.txt", "text": "h\n"})
        await em.wait(ev("create", f"{D}/h.txt"), "h create", 15)
        write_mirror(f"{D}/h.txt", "h and local work\n")
        os.unlink(os.path.join(live, "h.txt"))
        await em.wait(ev("delete", f"{D}/h.txt", held=True), "held delete", 15)
        assert open(mp(f"{D}/h.txt")).read() == "h and local work\n"
        em.send({"t": "file", "op": "create", "path": f"{D}/h.txt", "text": "h and local work\n"})
        await em.wait(ev("create", f"{D}/h.txt", sha1=sha1("h and local work\n")), "re-create", 15)
        assert open(os.path.join(live, "h.txt")).read() == "h and local work\n"
        ok("remote delete over a local edit is held; Emacs re-creates the file")
        print("all live scenarios passed")
    finally:
        if br:
            await br.close()
        await em.stop()
        shutil.rmtree(live, ignore_errors=True)
        shutil.rmtree(tmp, ignore_errors=True)


asyncio.run(main())
