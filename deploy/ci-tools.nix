let
  version = "1.4.0";
  release = "0.4.1";
  source = {
    url = "https://github.com/numtide/iets/releases/download/v${release}/iets-${release}-x86_64-linux";
    hash = "sha256-x+r/clD8dhpuhtvICJ8ubZpfyYyVhbNinZtNGG0n8ww=";
  };
in {
  bootstrap = builtins.fetchurl {
    inherit (source) url;
    sha256 = source.hash;
  };
  packages = pkgs: {
    nix-fast-build = pkgs.nix-fast-build.overridePythonAttrs (old: {
      inherit version;
      src = pkgs.fetchFromGitHub {
        owner = "Mic92";
        repo = "nix-fast-build";
        tag = version;
        hash = "sha256-sH/KWX8NO8iurnnkI7w8eWMkbnRBbvEIK9IW4LnR0qQ=";
      };
      meta = old.meta // {changelog = "https://github.com/Mic92/nix-fast-build/releases/tag/${version}";};
    });
    iets =
      pkgs.runCommand "iets-${release}" {
        meta = {
          mainProgram = "iets";
          platforms = ["x86_64-linux"];
        };
      } ''
        install -Dm755 ${pkgs.fetchurl source} "$out/bin/iets"
        "$out/bin/iets" --version
      '';
  };
}
