# gps-tag-box

On-box Rust service for the EC21-AU + STM32 GPS Tag hardware box. Connects `ec21d` (LTE, GNSS, SMS, GPIO Pin 3) and `ec21-boardd` (IMU guards, NFC ST25DV16K, buzzer, LED, watchdog) to `gps-tag-server` over MQTT using the shared `box-proto` crate.

## Build & Deploy

Inside the Nix dev shell (`nix develop`):

```bash
cargo test                                                  # host unit tests
cargo build --release --target armv7-unknown-linux-musleabihf
./deploy.sh                                                 # copy to root@10.42.0.2
./deploy.sh --enable                                        # ...and enable at boot
```

## Shared crates and embedded logic

`box-proto` (from `gps-tag-server`) and `ec21-client` (from `ec21-mainline-alpine`) are git dependencies pinned in `Cargo.lock`, so a fresh clone builds on its own. To pick up newly pushed changes: `cargo update -p box-proto` or `cargo update -p ec21-client`.

To build against unpushed changes in sibling checkouts (`../gps-tag-server`, `../../Mixed/ec21-mainline-alpine`), opt in to the local override:

```bash
cargo --config .cargo/local-deps.toml build --example test_box
```

Cargo rewrites `Cargo.lock` without the git pins while the override is active, so run `git checkout Cargo.lock` before committing.

The factory-default game logic (`assets/box_logic.wasm`) is vendored from `gps-tag-server` and embedded in the binary; the server replaces it over the air at runtime. `scripts/update-logic-wasm.sh` rebuilds it in `../gps-tag-server`, copies it here and records the source commit and hash in `assets/box_logic.wasm.txt` (marked `-dirty` for uncommitted changes). `cargo test` then rejects a module whose ABI version doesn't match the host. Commit a refreshed module only once its source is committed and pushed.

## Configuration

Configure `/etc/conf.d/gps-tag-box` on the box (e.g. `MQTT_HOST`, `MQTT_USER`, `MQTT_PASS`) and restart with `rc-service gps-tag-box restart`. Logs: `grep gps-tag-box /var/log/messages`.
