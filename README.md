# xlerobot_teleops

Drive an [XLeRobot](https://github.com/Vector-Wangel/XLeRobot) from a browser. One Rust binary runs **on the robot
computer**, serves a single embedded page, and relays between that page and the
[xlerobot_rust](https://github.com/thingtank-in/xlerobot_rust) runtime socket. The runtime owns the motors and the
cameras; this program never opens a serial port or a camera. The shape is
[microduck](https://github.com/pollen-robotics/microduck)'s `mediad`: the page is one more client of the robot daemon,
no Node, no Python on the board. Design: [xlerobot_architecture/docs/06-teleops.md](https://github.com/thingtank-in/xlerobot_architecture/blob/main/docs/06-teleops.md).

```
browser  <-- HTTP + one WebSocket (JSON + binary JPEG) -->  xlerobot_teleops  <-- Unix socket -->  xlerobot_runtime
```

## Demo

[![the page while driving](docs/demo/interface.jpg)](docs/demo/interface.mp4)

- [`docs/demo/interface.mp4`](docs/demo/interface.mp4): the page in a browser on a laptop, over WiFi, while both arms,
  the head and the base are driven (small moves). 43 s.
- [`docs/demo/cameras.mp4`](docs/demo/cameras.mp4): the three camera streams of the same run, recorded off the socket
  by a second client at the same time, with their real frame timing. 35 s.
- [`docs/demo/drive.py`](docs/demo/drive.py): the script that drove the page (Chrome DevTools Protocol) and recorded
  the frames, so the demo can be redone.

## Run

On the robot computer, with the runtime up (`xlerobot_runtime` serving `/run/xlerobot/robotd.sock` or
`~/.xlerobot/robotd.sock`):

```bash
cargo run --release                        # http://<robot>:8080/
cargo run --release -- --listen 0.0.0.0:8080 --socket ~/.xlerobot/robotd.sock
```

Open the page from any machine on the LAN. Several tabs may watch; one drives.

## Stop

Two steps, in this order, so nothing is left holding torque:

```bash
robotctl release                 # torque off on every joint, base zeroed (hold the arms, they go slack)
pkill -TERM -f xlerobot_teleops  # or Ctrl-C in its terminal; or: sudo systemctl stop xlerobot-teleops
```

`robotctl` is `cargo build --release -p xlerobot_ipc --example robotctl` in xlerobot_rust
(`target/release/examples/robotctl`). The page's **Release** button does the same as the first line.
On SIGTERM or Ctrl-C the server stops any motion, hands the runtime back and exits; it does not touch
torque, so an arm holding a pose does not drop if the server is restarted. The runtime keeps serving
the socket; stop it last (`pkill -TERM -f xlerobot_runtime`, or `sudo systemctl stop xlerobot-runtime`).

## The page

| Control | What it sends |
|---|---|
| **Take control** | claims the runtime for this tab (`robot.claim`). Other tabs keep watching. |
| **Take over from tab N** | shown while another tab drives. After a confirm, the robot is stopped (`robot.stop`) and control moves to this tab; torque stays as it was. For a tab left open in another window or on another machine. |
| **Torque on / off** | `robot.enable`. Joints hold their position when on. |
| **Home** | `robot.home`, after a confirm: every joint to its home pose. |
| **Release** | `robot.release`, after a confirm: motion stopped, torque **off** everywhere. Hold the arms. |
| **STOP** / <kbd>space</kbd> | `robot.stop`: goals frozen at the present position, base zeroed. Works from any tab. |
| Arm sliders | targets in LeRobot normalised units (-100..100, gripper 0..100). The page ramps the goal toward the target at "arm speed" units per tick, 20 ticks/s, so a slider thrown across its range moves the joint smoothly instead of at the bus's step limit. |
| Head sliders, <kbd>I</kbd><kbd>K</kbd><kbd>J</kbd><kbd>L</kbd> | `robot.head` in degrees, 1 deg per tick while held. |
| Arrows, <kbd>[</kbd> <kbd>]</kbd>, <kbd>1</kbd><kbd>2</kbd><kbd>3</kbd> | `robot.base` at 20 Hz while held (0.1 / 0.2 / 0.3 m/s, 30 / 60 / 90 deg/s), one zero on release. The runtime stops the wheels by itself 500 ms after the last command, so a dead tab cannot keep the base rolling. |
| <kbd>Q</kbd><kbd>E</kbd> <kbd>R</kbd><kbd>F</kbd> <kbd>T</kbd><kbd>G</kbd> / <kbd>7</kbd><kbd>9</kbd> <kbd>/</kbd><kbd>*</kbd> <kbd>+</kbd><kbd>-</kbd> | shoulder pan, wrist roll, gripper of the left / right arm, the old laptop teleop's keys. |

When the driving tab closes or loses its connection the robot is stopped and control is handed back; torque stays as it
was so an arm does not drop. A tab that stops reading for 5 s (asleep, frozen, on a dead link) is closed by the server
the same way, so it cannot keep control; the page reconnects by itself as a watcher. Camera images are the cameras' own MJPG frames, passed through untouched at the camera's
rate (640x480 wrists, 640x360 head), one `<img>` per camera.

Not here yet: end-effector (x/y/pitch) keys, which need `xlerobot_kinematics`; a gamepad; WebRTC.

## WebSocket protocol

Text frames are JSON. Server to browser: `hello {you, cameras, driver}`, `state {...RobotState}` at 30 Hz,
`driver {id|null}`, `error {msg}`. Browser to server: `drive {take_over?}`, `enable {on}`, `home`, `stop`, `release`,
`arm {arm, joints, unit}`, `head {pan?, tilt?}` (deg), `base {vx, vy, wz}` (m/s, m/s, deg/s). Binary frames:
`[id_len u8][camera id][JPEG]`.

## Build for the board

`xlerobot_ipc` is a git dependency on `xlerobot_rust` (pinned by `rev` in `Cargo.toml`). The board builds it directly
(`cargo build --release` on the Jetson), or cross-compile with `--target aarch64-unknown-linux-gnu`. A systemd unit for
the Orin lives with the other board-only files in the private `orin` repo.

## Licence

Apache-2.0.
