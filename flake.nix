{
  description = "Shared Nix packages with local metadata for ARC and Kubernetes builders";
  inputs.nixpkgs.url = "github:NixOS/nixpkgs/b6018f87da91d19d0ab4cf979885689b469cdd41";
  inputs.runnerPkgs.url = "github:NixOS/nixpkgs/630f85a416ac9d0ae70c934318298a27307e482f";
  outputs = {
    self,
    nixpkgs,
    runnerPkgs,
  }: let
    system = "x86_64-linux";
    pkgs = import nixpkgs {inherit system;};
    package = import ./default.nix {inherit pkgs;};
    githubRunner = (import runnerPkgs {inherit system;}).github-runner;
  in {
    packages.${system} = {
      default = package;
      distributed-nix = package;
      deploymentTools = pkgs.buildEnv {
        name = "distributed-nix-deployment-tools";
        paths = [pkgs.kubernetes-helm pkgs.kubectl pkgs.kind];
      };
      github-runner = githubRunner;
      arcImage = import ./deploy/image {inherit pkgs package githubRunner;};
      image = import ./deploy/image {inherit pkgs package;};
    };
    checks.${system}.distributed-nix = package;
    devShells.${system}.default = pkgs.mkShell {
      inputsFrom = [package];
      nativeBuildInputs = [pkgs.cargo pkgs.rustc pkgs.rustfmt pkgs.util-linux pkgs.nixVersions.latest.out];
      NIX_CONFIG = "experimental-features = nix-command flakes ca-derivations";
    };
  };
}
