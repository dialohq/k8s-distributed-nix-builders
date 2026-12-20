{pkgs}: let
  nix = assert pkgs.nixVersions.latest.version == "2.33.6";
    pkgs.nixVersions.nixComponents_2_33.overrideScope (_: prev: {
      nix-store = prev.nix-store.overrideAttrs (old: {
        patches = (old.patches or []) ++ [./native/store-replay.patch ./native/sqlite-wal.patch];
      });
    });
in
  pkgs.rustPlatform.buildRustPackage {
    pname = "distributed-nix";
    version = (builtins.fromTOML (builtins.readFile ./Cargo.toml)).package.version;
    src = pkgs.lib.fileset.toSource {
      root = ./.;
      fileset = pkgs.lib.fileset.unions [./src ./native ./proto ./tests ./Cargo.toml ./Cargo.lock ./build.rs];
    };
    nativeBuildInputs = [pkgs.pkg-config pkgs.protobuf];
    buildInputs = [nix.nix-main nix.nix-store pkgs.nlohmann_json pkgs.sqlite];
    nativeCheckInputs = [pkgs.util-linux pkgs.nixVersions.latest.out];
    preCheck = ''
      export NIX_CONFIG="experimental-features = nix-command flakes ca-derivations"
    '';
    cargoLock.lockFile = ./Cargo.lock;
  }
