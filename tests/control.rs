//! Who holds control, end to end: the real binary against a fake runtime on a temporary socket,
//! driven by WebSocket clients the way browser tabs drive it. No hardware.

use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;
use xlerobot_ipc::{
    CameraInfo, ConnId, FrameHeader, Handler, Notification, Reply, Request, RpcError, Server,
};

/// Big frames at 30 fps, so a client that stops reading fills its socket buffers in about a second.
const FRAME_BYTES: usize = 512 * 1024;

/// Answers what the bridge asks and records every method it is sent.
struct FakeRuntime {
    calls: Mutex<Vec<String>>,
}

impl Handler for FakeRuntime {
    fn call(&self, _conn: &ConnId, req: &Request) -> Result<Reply, RpcError> {
        self.calls.lock().unwrap().push(req.method.clone());
        let ok = Ok(Reply::Value(json!({"ok": true})));
        match req.method.as_str() {
            "robot.subscribe" => {
                let (tx, rx) = mpsc::channel::<String>();
                std::thread::spawn(move || {
                    for seq in 0.. {
                        let state = json!({"t_ns": 0, "seq": seq, "mode": "idle", "owner": null, "fault": null,
                            "arms": {}, "head": [], "base": {"vx": 0.0, "vy": 0.0, "wz": 0.0, "watchdog_ok": true}, "bus": {}});
                        if tx
                            .send(Notification::new("robot.state", state).to_line())
                            .is_err()
                        {
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(33));
                    }
                });
                Ok(Reply::Subscribe(rx))
            }
            "camera.list" => Ok(Reply::Value(
                serde_json::to_value(vec![CameraInfo {
                    id: "cam".into(),
                    device: "fake".into(),
                    width: 640,
                    height: 480,
                    fps: 30,
                }])
                .unwrap(),
            )),
            "camera.subscribe" => {
                let (tx, rx) = mpsc::sync_channel(1);
                std::thread::spawn(move || {
                    let jpeg = Arc::new(vec![0xAB_u8; FRAME_BYTES]);
                    for seq in 0.. {
                        let h = FrameHeader {
                            id: "cam".into(),
                            seq,
                            t_ns: 0,
                            w: 640,
                            h: 480,
                        };
                        if tx.send((h, jpeg.clone())).is_err() {
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(33));
                    }
                });
                Ok(Reply::Frames(rx))
            }
            _ => ok,
        }
    }

    fn disconnected(&self, _conn: &ConnId) {}
}

struct Rig {
    child: Child,
    port: u16,
    runtime: Arc<FakeRuntime>,
    _dir: PathBuf,
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self._dir);
    }
}

impl Rig {
    fn start(name: &str) -> Rig {
        let dir = std::env::temp_dir().join(format!("teleops-test-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let sock = dir.join("robotd.sock");
        let runtime = Arc::new(FakeRuntime {
            calls: Mutex::new(Vec::new()),
        });
        let server = Server::bind(&sock).unwrap();
        let h: Arc<dyn Handler> = runtime.clone();
        std::thread::spawn(move || server.serve(h));

        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let child = Command::new(env!("CARGO_BIN_EXE_xlerobot_teleops"))
            .args(["--listen", &format!("127.0.0.1:{port}"), "--socket"])
            .arg(&sock)
            .spawn()
            .unwrap();
        Rig {
            child,
            port,
            runtime,
            _dir: dir,
        }
    }

    fn calls(&self, method: &str) -> usize {
        self.runtime
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|m| *m == method)
            .count()
    }
}

type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Connect as a tab; returns the socket and the tab id from `hello`.
async fn tab(rig: &Rig) -> (Ws, u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut ws = loop {
        match tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{}/ws", rig.port)).await {
            Ok((ws, _)) => break ws,
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await
            }
            Err(e) => panic!("connect: {e}"),
        }
    };
    let hello = next_text(&mut ws, |m| m["type"] == "hello").await;
    (ws, hello["you"].as_u64().unwrap())
}

async fn send(ws: &mut Ws, v: Value) {
    ws.send(Message::Text(v.to_string().into())).await.unwrap();
}

/// Read until a text message matches, skipping state and frames. Panics after 10 s.
async fn next_text(ws: &mut Ws, want: impl Fn(&Value) -> bool) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(m) = ws.next().await {
            if let Message::Text(t) = m.expect("socket error") {
                let v: Value = serde_json::from_str(&t).unwrap();
                if want(&v) {
                    return v;
                }
            }
        }
        panic!("socket closed");
    })
    .await
    .expect("no matching message within 10 s")
}

fn is_error(v: &Value) -> bool {
    v["type"] == "error"
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_tab_takes_over_after_asking() {
    let rig = Rig::start("takeover");
    let (mut a, ida) = tab(&rig).await;
    let (mut b, idb) = tab(&rig).await;

    send(&mut a, json!({"type": "drive"})).await;
    next_text(&mut a, |m| m["type"] == "driver" && m["id"] == ida).await;

    // A plain drive from the other tab is refused and names the driver.
    send(&mut b, json!({"type": "drive"})).await;
    let e = next_text(&mut b, is_error).await;
    assert_eq!(e["msg"], format!("tab {ida} is driving"));

    // Taking over stops the robot, then moves control.
    let stops = rig.calls("robot.stop");
    send(&mut b, json!({"type": "drive", "take_over": true})).await;
    next_text(&mut b, |m| m["type"] == "driver" && m["id"] == idb).await;
    next_text(&mut a, |m| m["type"] == "driver" && m["id"] == idb).await;
    assert!(
        rig.calls("robot.stop") > stops,
        "take over did not stop the robot first"
    );

    // The old tab is a watcher now.
    send(&mut a, json!({"type": "enable", "on": true})).await;
    let e = next_text(&mut a, is_error).await;
    assert_eq!(e["msg"], "take control first");
    send(&mut b, json!({"type": "enable", "on": true})).await;
    send(&mut b, json!({"type": "stop"})).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(rig.calls("robot.enable"), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tab_that_stops_reading_loses_control() {
    let rig = Rig::start("stall");
    let (mut a, ida) = tab(&rig).await;
    let (mut b, _) = tab(&rig).await;
    send(&mut a, json!({"type": "drive"})).await;
    next_text(&mut a, |m| m["type"] == "driver" && m["id"] == ida).await;
    next_text(&mut b, |m| m["type"] == "driver" && m["id"] == ida).await;

    // Tab A never reads again. Its buffers fill with frames; the server must close it and hand
    // control back, which tab B (still reading) hears as `driver: null`.
    let t0 = Instant::now();
    tokio::time::timeout(
        Duration::from_secs(20),
        next_text(&mut b, |m| m["type"] == "driver" && m["id"].is_null()),
    )
    .await
    .expect("stalled tab kept control");
    eprintln!("control freed after {:?}", t0.elapsed());

    send(&mut b, json!({"type": "drive"})).await;
    next_text(&mut b, |m| m["type"] == "driver" && !m["id"].is_null()).await;
    drop(a);
}
