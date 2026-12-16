{
  description = "GPS Tag EC21 box service (Rust, static armv7 musl)";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    utils.url = "github:numtide/flake-utils";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = { self, nixpkgs, utils, rust-overlay }:
    utils.lib.eachDefaultSystem (system:
      let
        overlays = [ (import rust-overlay) ];
        pkgs = import nixpkgs { inherit system overlays; };

        target = "armv7-unknown-linux-musleabihf";
        targetEnv = "ARMV7_UNKNOWN_LINUX_MUSLEABIHF";

        rustToolchain = pkgs.rust-bin.stable.latest.default.override {
          targets = [ target ];
          extensions = [ "rust-src" "rust-analyzer" "clippy" "rustfmt" ];
        };
      in
      {
        devShells.default = with pkgs; mkShell {
          buildInputs = [
            rustToolchain
            qemu-user
            openssh
          ];
          RUST_SRC_PATH = "${rustToolchain}/lib/rustlib/src/rust/library";
          "CARGO_TARGET_${targetEnv}_LINKER" = "rust-lld";
          "CARGO_TARGET_${targetEnv}_RUNNER" = "qemu-arm";
        };
      }
    );
}
