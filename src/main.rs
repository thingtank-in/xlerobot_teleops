//! `xlerobot_teleops`: the browser console for an XLeRobot, served from the robot computer.
//!
//! The runtime (`xlerobot_rust`) owns the motors and cameras and serves a Unix socket. This
//! binary is one of its clients: it serves one embedded page over HTTP and relays between the
//! page's WebSocket and that socket. Nothing here touches a serial port or a camera.

mod bridge;
mod ws;

use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use anyhow::Result;
use axum::Router;
use axum::response::Html;
use axum::routing::get;
use clap::Parser;
use tokio::sync::{Mutex, broadcast};

const PAGE: &str = include_str!("../static/index.html");

#[derive(Parser)]
#[command(
    version,
    about = "Browser teleoperation for XLeRobot, served on the robot"
)]
struct Args {
    /// Address to serve on. The page is reachable from any machine on the LAN.
    #[arg(long, default_value = "0.0.0.0:8080")]
    listen: String,
    /// The runtime socket. Default: /run/xlerobot/robotd.sock, else ~/.xlerobot/robotd.sock.
    #[arg(long)]
    socket: Option<std::path::PathBuf>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let socket = args
        .socket
        .unwrap_or_else(xlerobot_ipc::default_socket_path);
    println!("runtime socket: {}", socket.display());
    let bridge = bridge::Bridge::start(socket);
    let (driver_tx, _) = broadcast::channel(4);
    let app = Arc::new(ws::App {
        bridge,
        driver: Mutex::new(None),
        next_id: AtomicU64::new(0),
        driver_tx,
    });
    let router = Router::new()
        .route("/", get(|| async { Html(PAGE) }))
        .route("/ws", get(ws::upgrade))
        .with_state(app.clone());
    let listener = tokio::net::TcpListener::bind(&args.listen).await?;
    println!("serving http://{}/", listener.local_addr()?);
    let bridge = app.bridge.clone();
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    // Ctrl-C or SIGTERM: stop any motion and give the runtime back. Torque is left as it is so an
    // arm that is holding a pose does not drop; `robotctl release` or the page's Release does that.
    let _ = tokio::task::spawn_blocking(move || {
        let _ = bridge.stop();
        bridge.drop_control();
    })
    .await;
    println!("stopped");
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("SIGTERM handler");
    tokio::select! {
        _ = ctrl_c => {},
        _ = term.recv() => {},
    }
    println!("shutting down: stopping the robot, handing control back");
}
