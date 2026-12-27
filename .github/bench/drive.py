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

t = Term([exe, "try", "--name", "Ann"])
time.sleep(3); t.show("start")
t.p.write("\x1b[C"); time.sleep(1); t.p.write("s"); time.sleep(0.7); t.p.write(" ")
t.p.write("r"); time.sleep(0.5)
t.p.write("\r"); time.sleep(0.2); t.p.write("hello everybody"); time.sleep(0.2); t.show("typing"); t.p.write("\r")
time.sleep(6); t.show("good line")
t.p.write("b"); time.sleep(8); t.show("bad line")
t.p.write("f"); time.sleep(5); t.show("bad line and file")
t.p.write("a"); time.sleep(20); t.show("later")
n = len(t.raw); time.sleep(5); print("bytes a second to the terminal:", (len(t.raw) - n) / 5)
t.p.write("\x03"); time.sleep(3)
print("alive after ctrl-c:", t.p.isalive(), "end of output:", repr(t.raw[-60:]))
t = Term([exe, "try"], 34, 46)
time.sleep(4); t.show("phone")
if not win:
    os.kill(t.p.pid, signal.SIGTERM); time.sleep(1)
    print("alive after TERM:", t.p.isalive(), "end of output:", repr(t.raw[-60:]))
    sh = Term(["sh", "-c", "stty -a > a.txt; " + exe + " try; stty -a > b.txt; cmp a.txt b.txt && echo SAME"])
    time.sleep(3); sh.p.write("q"); time.sleep(3); print("stty after q:", repr(sh.raw[-60:]))
    sh = Term(["bash", "-c", "stty -a > a.txt; " + exe + " try & P=$!; fg 2>/dev/null; stty -a > b.txt"])
else:
    t.p.write("q"); time.sleep(2); print("alive after q:", t.p.isalive())
