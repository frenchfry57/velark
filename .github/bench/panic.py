import os, sys, time, threading, signal
import pyte
win = os.name == "nt"
if win:
    from winpty import PtyProcess
else:
    from ptyprocess import PtyProcessUnicode as PtyProcess
exe = os.path.join("target", "release", "velark-demo" + (".exe" if win else ""))

class Term:
    def __init__(self, args, rows=24, cols=80):
        self.screen = pyte.Screen(cols, rows)
        self.stream = pyte.Stream(self.screen)
        self.raw = ""
        self.p = PtyProcess.spawn(args, dimensions=(rows, cols))
        threading.Thread(target=self.pump, daemon=True).start()
    def pump(self):
        while True:
            try:
                d = self.p.read(4096)
            except EOFError:
                return
            except Exception as e:
                print("read ended", repr(e)); return
            self.raw += d
            self.stream.feed(d)
    def show(self, what):
        print("-----", what)
        for l in self.screen.display: print("|" + l + "|")
        sys.stdout.flush()

for key in "PO":
    if win:
        t = Term([exe, "try"])
    else:
        t = Term(["sh", "-c", "stty -a > a.txt; " + exe + " try; stty -a > b.txt; diff a.txt b.txt && echo SAME"])
    time.sleep(3); t.p.write(key); time.sleep(3)
    print("panic", key, "alive:", t.p.isalive()); t.show("after")
