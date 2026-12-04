//! The bridge to the runtime socket: three kinds of connection, all blocking `xlerobot_ipc`
//! clients on their own threads, fanned out to the browsers through tokio broadcast channels.
//!
//! - one state subscriber (`robot.subscribe` at `STATE_HZ`), reconnecting when the runtime goes away
//! - one frame stream per camera (`camera.subscribe`), likewise
//! - one control connection that holds the runtime's ownership for the browser that is driving.
//!   The runtime stops motion when this connection drops, so it is opened lazily and closed on
//!   `release`.

use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::Value;
use tokio::sync::broadcast;
use xlerobot_ipc::{ArmIntent, CameraInfo, Client, Unit};

pub const STATE_HZ: f64 = 30.0;
const RECONNECT: Duration = Duration::from_secs(1);

pub struct Bridge {
    socket: std::path::PathBuf,
    pub state_tx: broadcast::Sender<Arc<String>>,
    pub frame_tx: broadcast::Sender<(Arc<str>, Arc<Vec<u8>>)>,
    pub cameras: Mutex<Vec<CameraInfo>>,
    control: Mutex<Option<Client>>,
}

impl Bridge {
    pub fn start(socket: std::path::PathBuf) -> Arc<Self> {
        let (state_tx, _) = broadcast::channel(4);
        let (frame_tx, _) = broadcast::channel(8);
        let b = Arc::new(Self {
            socket,
            state_tx,
            frame_tx,
            cameras: Mutex::new(Vec::new()),
            control: Mutex::new(None),
        });
        let s = b.clone();
        thread::Builder::new()
            .name("state".into())
            .spawn(move || s.state_loop())
            .expect("spawn");
        let c = b.clone();
        thread::Builder::new()
            .name("cameras".into())
            .spawn(move || c.camera_loop())
            .expect("spawn");
        b
    }

    fn state_loop(&self) {
        loop {
            if let Err(e) = self.state_once() {
                eprintln!("state stream: {e:#}; retrying in {RECONNECT:?}");
            }
            thread::sleep(RECONNECT);
        }
    }

    fn state_once(&self) -> Result<()> {
        let mut c = Client::connect(&self.socket)?;
        c.subscribe(STATE_HZ)?;
        loop {
            match c.next_notification(Duration::from_secs(3))? {
                Some(n) if n.method == "robot.state" => {
                    let mut v = n.params;
                    if let Value::Object(m) = &mut v {
                        m.insert("type".into(), Value::String("state".into()));
                    }
                    let _ = self.state_tx.send(Arc::new(v.to_string()));
                }
                Some(_) => {}
                None => anyhow::bail!("no state for 3 s"),
            }
        }
    }

    /// Discover the cameras, then run one streaming thread per camera for as long as it lasts.
    fn camera_loop(self: Arc<Self>) {
        loop {
            match Client::connect(&self.socket).and_then(|mut c| c.camera_list()) {
                Ok(list) => {
                    println!(
                        "cameras: {}",
                        list.iter()
                            .map(|c| format!("{} {}x{}", c.id, c.width, c.height))
                            .collect::<Vec<_>>()
                            .join(", ")
                    );
                    *self.cameras.lock().unwrap() = list.clone();
                    let mut handles = Vec::new();
                    for cam in list {
                        let me = self.clone();
                        let id: Arc<str> = cam.id.clone().into();
                        handles.push(thread::spawn(move || {
                            if let Err(e) = me.frames_once(&id) {
                                eprintln!("camera {id}: {e:#}");
                            }
                        }));
                    }
                    for h in handles {
                        let _ = h.join();
                    }
                }
                Err(e) => eprintln!("camera list: {e:#}; retrying in {RECONNECT:?}"),
            }
            thread::sleep(RECONNECT);
        }
    }

    fn frames_once(&self, id: &Arc<str>) -> Result<()> {
        let c = Client::connect(&self.socket)?;
        let mut s = c.into_frame_stream(id, 30.0)?;
        s.set_timeout(Some(Duration::from_secs(5)))?;
        loop {
            let (_h, jpeg) = s.next_frame()?;
            if jpeg.is_empty() {
                continue; // keepalive
            }
            let _ = self.frame_tx.send((id.clone(), Arc::new(jpeg)));
        }
    }

    /// Run `f` on the control connection, opening and claiming it first if needed. A failed call
    /// drops the connection so the next one reconnects.
    pub fn control<T>(&self, f: impl FnOnce(&mut Client) -> Result<T>) -> Result<T> {
        let mut guard = self.control.lock().unwrap();
        if guard.is_none() {
            let mut c = Client::connect(&self.socket).context("connect to runtime")?;
            let r = c.claim("teleops")?;
            if r.get("ok") != Some(&Value::Bool(true)) {
                anyhow::bail!(
                    "runtime is owned by {}",
                    r.get("owner")
                        .and_then(|v| v.as_str())
                        .unwrap_or("someone else")
                );
            }
            *guard = Some(c);
        }
        let out = f(guard.as_mut().unwrap());
        if out.is_err() {
            *guard = None;
        }
        out
    }

    /// Close the control connection: the runtime stops motion when its owner disconnects.
    pub fn drop_control(&self) {
        *self.control.lock().unwrap() = None;
    }

    pub fn stop(&self) -> Result<()> {
        // Anyone may stop, owner or not: use a fresh connection so it works even when control is gone.
        let mut c = Client::connect(&self.socket)?;
        c.stop()?;
        Ok(())
    }

    pub fn enable(&self, on: bool) -> Result<()> {
        self.control(|c| c.enable(on).map(|_| ()))
    }

    pub fn home(&self) -> Result<()> {
        self.control(|c| c.home().map(|_| ()))
    }

    pub fn release(&self) -> Result<()> {
        let r = self.control(|c| c.release().map(|_| ()));
        self.drop_control();
        r
    }

    pub fn arm(&self, intent: &ArmIntent) -> Result<()> {
        self.control(|c| c.arm(intent).map(|_| ()))
    }

    pub fn head(&self, pan: Option<f64>, tilt: Option<f64>) -> Result<()> {
        self.control(|c| c.head(pan, tilt, Unit::Deg).map(|_| ()))
    }

    pub fn base(&self, vx: f64, vy: f64, wz: f64) -> Result<()> {
        self.control(|c| c.base(vx, vy, wz).map(|_| ()))
    }
}
