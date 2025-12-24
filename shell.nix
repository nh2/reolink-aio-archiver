{ pkgs ? import <nixpkgs> {} }:

let
  envBuildInputs = [
    (pkgs.python3Packages.python.withPackages (ps: [
      ps.aiohttp
      ps.reolink-aio
    ]))
    pkgs.basedpyright
  ];

  check = pkgs.runCommand "check-basedpyright" {
    buildInputs = envBuildInputs;
  } ''
    cp '${./reolink_aio_archiver.py}' reolink_aio_archiver.py
    cp '${./pyproject.toml}' pyproject.toml
    basedpyright reolink_aio_archiver.py
    touch "$out"
  '';

in
pkgs.mkShell {
  buildInputs = envBuildInputs;

  shellHook = ''
    echo "Reolink AIO Archiver development environment"
    export PYTHONPATH=$PYTHONPATH:$(pwd)
  '';

  # Expose the check as an attribute for easy running
  passthru = {
    inherit check;
  };
}
