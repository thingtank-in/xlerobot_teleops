//! One WebSocket per browser tab. Text frames are JSON both ways; binary frames carry one JPEG:
//! `[id_len: u8][id bytes][jpeg]`.
//!
//! Server to browser: `{"type":"hello", cameras, you}`, `{"type":"state", ...RobotState}`,
//! `{"type":"driver", id|null}`, `{"type":"error", msg}`.
//! Browser to server: `{"type":"drive"}` take control, `{"type":"enable", on}`, `home`, `stop`,
//! `release`, `{"type":"arm", arm, joints, unit}`, `{"type":"head", pan?, tilt?}`,
//! `{"type":"base", vx, vy, wz}`.
//!
//! One tab drives at a time; the rest watch. When the driving tab goes away the robot is stopped
//! and control is handed back (torque stays as it was, so an arm does not drop).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::response::Response;
use serde::Deserialize;
use serde_json::json;
use tokio::sync::{Mutex, Notify, broadcast, mpsc};
use xlerobot_ipc::{ArmIntent, Unit};

use crate::bridge::Bridge;

/// The newest undelivered frame per camera for one tab.
type Latest = std::sync::Mutex<BTreeMap<Arc<str>, Arc<Vec<u8>>>>;

pub struct App {
    pub bridge: Arc<Bridge>,
    pub driver: Mutex<Option<u64>>,
    pub next_id: AtomicU64,
    pub driver_tx: broadcast::Sender<Option<u64>>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Inbound {
    Drive,
    Enable {
        on: bool,
    },
    Home,
    Stop,
    Release,
    Arm {
        arm: String,
        joints: BTreeMap<String, f64>,
        #[serde(default)]
        unit: Unit,
    },
    Head {
        pan: Option<f64>,
        tilt: Option<f64>,
    },
    Base {
        vx: f64,
        vy: f64,
        wz: f64,
    },
}

pub async fn upgrade(ws: WebSocketUpgrade, State(app): State<Arc<App>>) -> Response {
    ws.on_upgrade(move |socket| handle(socket, app))
}

async fn handle(socket: WebSocket, app: Arc<App>) {
    let id = app.next_id.fetch_add(1, Ordering::SeqCst) + 1;
    let (mut sink, mut source) = socket.split();
    use futures_util::{SinkExt, StreamExt};

    // Everything bound for the browser goes through one writer task. Text (state, driver,
    // errors) has a small queue and goes first. Frames keep only the newest per camera: on a link
    // that cannot carry three 30 fps streams the pictures get older-frame-skipping, not latency,
    // and the state keeps flowing.
    let (out_tx, mut out_rx) = mpsc::channel::<Message>(8);
    let latest: Arc<Latest> = Default::default();
    let frame_ready = Arc::new(Notify::new());
    let hello = json!({
        "type": "hello",
        "you": id,
        "cameras": *app.bridge.cameras.lock().unwrap(),
        "driver": *app.driver.lock().await,
    });
    let _ = out_tx.send(Message::Text(hello.to_string().into())).await;

    let writer = {
        let latest = latest.clone();
        let frame_ready = frame_ready.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    m = out_rx.recv() => match m {
                        Some(m) => { if sink.send(m).await.is_err() { break; } }
                        None => break,
                    },
                    _ = frame_ready.notified() => {
                        let pending: Vec<(Arc<str>, Arc<Vec<u8>>)> = std::mem::take(&mut *latest.lock().unwrap()).into_iter().collect();
                        for (cam, jpeg) in pending {
                            let mut buf = Vec::with_capacity(1 + cam.len() + jpeg.len());
                            buf.push(cam.len() as u8);
                            buf.extend_from_slice(cam.as_bytes());
                            buf.extend_from_slice(&jpeg);
                            if sink.send(Message::Binary(buf.into())).await.is_err() { return; }
                        }
                    }
                }
            }
        })
    };

    let mut state_rx = app.bridge.state_tx.subscribe();
    let mut frame_rx = app.bridge.frame_tx.subscribe();
    let mut driver_rx = app.driver_tx.subscribe();
    let fan = {
        let out_tx = out_tx.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    s = state_rx.recv() => match s {
                        // A full queue means the link is behind: skip this state, a newer one follows.
                        Ok(s) => { let _ = out_tx.try_send(Message::Text(s.as_str().into())); }
                        Err(broadcast::error::RecvError::Lagged(_)) => {}
                        Err(_) => break,
                    },
                    f = frame_rx.recv() => match f {
                        Ok((cam, jpeg)) => {
                            latest.lock().unwrap().insert(cam, jpeg);
                            frame_ready.notify_one();
                        }
                        Err(broadcast::error::RecvError::Lagged(_)) => {}
                        Err(_) => break,
                    },
                    d = driver_rx.recv() => match d {
                        Ok(d) => { let _ = out_tx.send(Message::Text(json!({"type":"driver","id":d}).to_string().into())).await; }
                        Err(broadcast::error::RecvError::Lagged(_)) => {}
                        Err(_) => break,
                    },
                }
            }
        })
    };

    while let Some(Ok(msg)) = source.next().await {
        let Message::Text(text) = msg else { continue };
        let cmd: Inbound = match serde_json::from_str(&text) {
            Ok(c) => c,
            Err(e) => {
                send_error(&out_tx, format!("bad message: {e}")).await;
                continue;
            }
        };
        let result = dispatch(&app, id, cmd).await;
        if let Err(e) = result {
            send_error(&out_tx, format!("{e:#}")).await;
        }
    }

    // Tab gone.
    let mut d = app.driver.lock().await;
    if *d == Some(id) {
        *d = None;
        let b = app.bridge.clone();
        let _ = tokio::task::spawn_blocking(move || {
            let _ = b.stop();
            b.drop_control();
        })
        .await;
        let _ = app.driver_tx.send(None);
    }
    drop(d);
    fan.abort();
    writer.abort();
}

async fn send_error(out: &mpsc::Sender<Message>, msg: String) {
    let _ = out
        .send(Message::Text(
            json!({"type":"error","msg":msg}).to_string().into(),
        ))
        .await;
}

async fn dispatch(app: &Arc<App>, id: u64, cmd: Inbound) -> anyhow::Result<()> {
    let b = app.bridge.clone();
    match cmd {
        Inbound::Stop => tokio::task::spawn_blocking(move || b.stop()).await?,
        Inbound::Drive => {
            let mut d = app.driver.lock().await;
            match *d {
                Some(other) if other != id => anyhow::bail!("tab {other} is driving"),
                _ => {
                    // Make sure the runtime is ours before saying so.
                    tokio::task::spawn_blocking(move || b.control(|_| Ok(()))).await??;
                    *d = Some(id);
                    let _ = app.driver_tx.send(Some(id));
                    Ok(())
                }
            }
        }
        other => {
            if *app.driver.lock().await != Some(id) {
                anyhow::bail!("take control first");
            }
            tokio::task::spawn_blocking(move || match other {
                Inbound::Enable { on } => b.enable(on),
                Inbound::Home => b.home(),
                Inbound::Release => b.release(),
                Inbound::Arm { arm, joints, unit } => b.arm(&ArmIntent { arm, joints, unit }),
                Inbound::Head { pan, tilt } => b.head(pan, tilt),
                Inbound::Base { vx, vy, wz } => b.base(vx, vy, wz),
                Inbound::Drive | Inbound::Stop => Ok(()),
            })
            .await?
        }
    }
}
