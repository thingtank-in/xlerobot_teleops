"""The demo in docs/demo: drive the teleop page in a Chrome window over the Chrome DevTools
Protocol while a second client records the three camera streams for the mosaic video.

    google-chrome --user-data-dir=/tmp/demo-chrome --remote-debugging-port=9333 --no-first-run \
        --window-size=1600,1000 --app=http://<robot>:8080/ &
    ffmpeg -f x11grab -framerate 30 -window_id <id from xwininfo> -i :0 -t 60 interface_raw.mp4 &
    XLEROBOT_HOST=<robot> uv run --with websockets python docs/demo/drive.py frames

Moves are small: wrist roll and gripper on the left arm, wrist flex, gripper and pan on the right,
head pan and tilt, base 10 cm forward and back and a short turn each way, then STOP.
"""
import asyncio, json, os, sys, time, urllib.request
import websockets

HOST = os.environ.get("XLEROBOT_HOST", "localhost")
PAGE_WS = f"ws://{HOST}:8080/ws"
OUT = sys.argv[1]
os.makedirs(OUT, exist_ok=True)

async def cdp_url():
    for _ in range(50):
        try:
            tabs = json.load(urllib.request.urlopen("http://127.0.0.1:9333/json"))
            for t in tabs:
                if t.get("type") == "page" and "8080" in t.get("url", ""):
                    return t["webSocketDebuggerUrl"]
        except Exception:
            pass
        await asyncio.sleep(0.2)
    raise SystemExit("no chrome tab")

class CDP:
    def __init__(self, ws): self.ws = ws; self.n = 0
    async def call(self, method, **params):
        self.n += 1; mid = self.n
        await self.ws.send(json.dumps({"id": mid, "method": method, "params": params}))
        while True:
            m = json.loads(await self.ws.recv())
            if m.get("id") == mid: return m.get("result")
    async def js(self, expr):
        r = await self.call("Runtime.evaluate", expression=expr, awaitPromise=True, returnByValue=True)
        return r.get("result", {}).get("value")
    async def key(self, key, code, seconds):
        await self.call("Input.dispatchKeyEvent", type="keyDown", key=key, code=code)
        await asyncio.sleep(seconds)
        await self.call("Input.dispatchKeyEvent", type="keyUp", key=key, code=code)
    async def slider(self, sel, delta):
        await self.js(f"(() => {{ const r = document.querySelector('{sel}'); r.value = +r.value + ({delta}); r.dispatchEvent(new Event('input')); return r.value; }})()")

async def record_frames(stop):
    """Save every frame of every camera with its arrival time, for the mosaic video."""
    counts = {}
    t0 = time.time()
    async with websockets.connect(PAGE_WS, max_size=2**22) as ws:
        with open(f"{OUT}/frames.txt", "w") as idx:
            while not stop.is_set():
                try:
                    m = await asyncio.wait_for(ws.recv(), timeout=0.5)
                except asyncio.TimeoutError:
                    continue
                if isinstance(m, bytes):
                    n = m[0]; cam = m[1:1+n].decode(); k = counts.get(cam, 0) + 1; counts[cam] = k
                    name = f"{cam}_{k:05d}.jpg"
                    with open(f"{OUT}/{name}", "wb") as f: f.write(m[1+n:])
                    idx.write(f"{time.time()-t0:.3f} {cam} {name}\n")
    print("frames:", counts)

async def main():
    url = await cdp_url()
    stop = asyncio.Event()
    rec = asyncio.create_task(record_frames(stop))
    async with websockets.connect(url, max_size=2**24) as ws:
        c = CDP(ws)
        await c.call("Runtime.enable")
        await c.js("document.body.focus()")
        await asyncio.sleep(2.0)                      # page connected, cameras up
        print("take control"); await c.js("document.getElementById('drive').click()"); await asyncio.sleep(1.5)
        if (await c.js("document.getElementById('enable').textContent")) == 'Torque on':
            print("torque on"); await c.js("document.getElementById('enable').click()")
        await asyncio.sleep(1.5)
        print("left arm: wrist roll, gripper")
        await c.slider('#left input[data-joint="wrist_roll"]', 20); await asyncio.sleep(1.5)
        await c.slider('#left input[data-joint="gripper"]', 25); await asyncio.sleep(1.5)
        await c.slider('#left input[data-joint="wrist_roll"]', -20); await asyncio.sleep(1.5)
        await c.slider('#left input[data-joint="gripper"]', -25); await asyncio.sleep(1.5)
        print("right arm: wrist flex, gripper (keys for pan)")
        await c.slider('#right input[data-joint="wrist_flex"]', 12); await asyncio.sleep(1.5)
        await c.slider('#right input[data-joint="gripper"]', 25); await asyncio.sleep(1.5)
        await c.key('7', 'Digit7', 1.0); await asyncio.sleep(0.8)
        await c.key('9', 'Digit9', 1.0); await asyncio.sleep(0.8)
        await c.slider('#right input[data-joint="wrist_flex"]', -12); await asyncio.sleep(1.0)
        await c.slider('#right input[data-joint="gripper"]', -25); await asyncio.sleep(1.5)
        print("head")
        await c.key('j', 'KeyJ', 1.0); await asyncio.sleep(0.5)
        await c.key('l', 'KeyL', 1.0); await asyncio.sleep(0.5)
        await c.key('k', 'KeyK', 0.8); await asyncio.sleep(0.5)
        await c.key('i', 'KeyI', 0.8); await asyncio.sleep(0.8)
        print("base: forward, back, turn left, turn right")
        await c.key('ArrowUp', 'ArrowUp', 1.0); await asyncio.sleep(0.8)
        await c.key('ArrowDown', 'ArrowDown', 1.0); await asyncio.sleep(0.8)
        await c.key('[', 'BracketLeft', 1.0); await asyncio.sleep(0.8)
        await c.key(']', 'BracketRight', 1.0); await asyncio.sleep(1.5)
        print("stop"); await c.js("document.getElementById('stop').click()"); await asyncio.sleep(1.5)
    stop.set(); await rec

asyncio.run(main())
