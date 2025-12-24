{ pkgs ? import <nixpkgs> {} }:

pkgs.mkShell {
  buildInputs = [
    (pkgs.python3Packages.python.withPackages (ps: with ps; [
      aiohttp
      reolink-aio
    ]))
  ];

  shellHook = ''
    echo "Reolink AIO Archiver development environment"
    export PYTHONPATH=$PYTHONPATH:$PWD
  '';
}
