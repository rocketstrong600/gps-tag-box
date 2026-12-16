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

Configure `/etc/conf.d/gps-tag-box` on the box (e.g. `MQTT_HOST`, `MQTT_USER`, `MQTT_PASS`) and restart with `rc-service gps-tag-box restart`. Logs: `grep gps-tag-box /var/log/messages`.
