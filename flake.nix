{
  description = "Baikor, a BitTorrent client, with its command line downloader and DHT node";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    crane.url = "github:ipetkov/crane";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    {
      self,
      nixpkgs,
      crane,
      rust-overlay,
    }:
    let
      inherit (nixpkgs) lib;
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
      ];
      forEachSystem = f: lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
      # The build environment of the packages and of the shell. On Linux it's nixpkgs' own
      # with mold for its linker (`useMoldLinker`: the compiler is given `-fuse-ld=mold` at
      # every link, and a mold that knows where the store's libraries are). On macOS it's
      # nixpkgs' own as it is, since mold doesn't link for macOS and the adapter refuses to.
      stdenvOf =
        pkgs: if pkgs.stdenv.hostPlatform.isLinux then pkgs.stdenvAdapters.useMoldLinker pkgs.stdenv else pkgs.stdenv;
      # crane with the Rust that rust-toolchain.toml names, which is the one rustup uses
      # outside of here, and not the one this nixpkgs happens to have.
      craneOf =
        pkgs:
        (crane.mkLib pkgs).overrideToolchain (
          p: (rust-overlay.lib.mkRustBin { } p).fromRustupToolchainFile ./rust-toolchain.toml
        );
    in
    {
      packages = forEachSystem (
        pkgs:
        let
          fs = lib.fileset;
          inherit (pkgs.stdenv.hostPlatform) isLinux isDarwin;
          craneLib = (craneOf pkgs).overrideScope (final: prev: { stdenvSelector = stdenvOf; });
          version = (lib.importTOML ./Cargo.toml).workspace.package.version;

          rustSources = fs.unions [
            ./Cargo.toml
            ./Cargo.lock
            ./.cargo
            ./dht
            ./dht_node
            ./downloader
            # a workspace member, so cargo wants its manifest even to build the others
            ./gui/src-tauri
          ];

          common = {
            inherit version;
            src = fs.toSource {
              root = ./.;
              fileset = rustSources;
            };
            strictDeps = true;
            # The tests want the network, and CI runs them.
            doCheck = false;
            # .cargo/config.toml links with clang and the mold at /usr/bin on x86_64 Linux,
            # neither of which is here. RUSTFLAGS replaces every rustflags in it, and the
            # linker cargo calls is put back to the build environment's own compiler. That
            # compiler links with mold too, by `stdenvOf` above and not by a flag here.
            env = {
              RUSTFLAGS = "--cfg tokio_unstable";
            }
            // lib.optionalAttrs isLinux {
              CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER = "cc";
            };
            # `cargo tauri build` sets the deployment target to the bundle's minimum system
            # version (10.13 unless tauri.conf.json says otherwise), and the crates that compile
            # C or Objective-C rebuild when it differs from what the dependencies were built
            # with. So everything is built with it.
            preBuild = lib.optionalString isDarwin "export MACOSX_DEPLOYMENT_TARGET=10.13";
            nativeBuildInputs = [ pkgs.pkg-config ];
            # What the app links is here too, for the one build of the dependencies below.
            buildInputs = [
              pkgs.aws-lc
              pkgs.sqlite
            ]
            ++ lib.optionals isLinux [
              pkgs.glib-networking
              pkgs.libayatana-appindicator
              pkgs.webkitgtk_4_1
              pkgs.xdotool
            ];
            meta.license = lib.licenses.mit;
          };

          # Every crate from outside the workspace, compiled once and handed to the three
          # packages, which then compile only the workspace's own. Rebuilt when Cargo.lock or
          # a Cargo.toml changes, not when the source does. Each package is built here the way
          # it is built for real, since which features a shared dependency gets depends on
          # what is built alongside it; `tauri/custom-protocol` is what `cargo tauri build`
          # turns on.
          cargoArtifacts = craneLib.buildDepsOnly (
            common
            // {
              pname = "baikor";
              buildPhaseCargoCommand = ''
                cargoWithProfile build --locked -p baikor --features tauri/custom-protocol
                cargoWithProfile build --locked -p downloader
                cargoWithProfile build --locked -p dht_node
              '';
            }
          );

          workspaceBinary =
            name:
            craneLib.buildPackage (
              common
              // {
                inherit cargoArtifacts;
                pname = name;
                cargoExtraArgs = "--locked -p ${name}";
                meta = common.meta // {
                  mainProgram = name;
                };
              }
            );

          baikor = craneLib.mkCargoDerivation (
            common
            // {
              inherit cargoArtifacts;
              pname = "baikor";

              src = fs.toSource {
                root = ./.;
                fileset = fs.union rustSources (
                  fs.difference ./gui (
                    fs.unions [
                      ./gui/e2e
                      ./gui/ui-tests
                      ./gui/README.md
                    ]
                  )
                );
              };

              pnpmRoot = "gui";
              pnpmDeps = pkgs.fetchPnpmDeps {
                pname = "baikor";
                inherit version;
                src = fs.toSource {
                  root = ./gui;
                  fileset = fs.unions [
                    ./gui/package.json
                    ./gui/pnpm-lock.yaml
                    ./gui/pnpm-workspace.yaml
                  ];
                };
                pnpm = pkgs.pnpm_11;
                fetcherVersion = 5;
                # Changes whenever gui/pnpm-lock.yaml does: a build with the old hash fails and
                # prints the new one.
                hash = "sha256-drmq8TZpClECPzon83KVrz9vkCGNUAVuhagAyiQk5vs=";
              };

              nativeBuildInputs =
                common.nativeBuildInputs
                ++ [
                  pkgs.cargo-tauri
                  pkgs.nodejs_26
                  pkgs.pnpm_11
                  pkgs.pnpmConfigHook
                ]
                ++ lib.optionals isLinux [ pkgs.wrapGAppsHook3 ];

              # On Linux the .deb's tree is the installed layout, with the .desktop file that
              # claims magnet links and .torrent files.
              buildPhaseCargoCommand = ''
                (cd gui && cargo tauri build --bundles ${if isDarwin then "app" else "deb"} -- --locked)
              '';

              doInstallCargoArtifacts = false;
              installPhaseCommand =
                if isDarwin then
                  ''
                    mkdir -p $out/Applications $out/bin
                    mv target/release/bundle/macos/Baikor.app $out/Applications/
                    ln -s $out/Applications/Baikor.app/Contents/MacOS/baikor $out/bin/baikor
                  ''
                else
                  ''
                    mkdir -p $out
                    mv target/release/bundle/deb/*/data/usr/* $out/
                  '';

              # The tray icon's library is opened by name at run time, which finds nothing in
              # the store.
              preFixup = lib.optionalString isLinux ''
                gappsWrapperArgs+=(
                  --prefix LD_LIBRARY_PATH : "${lib.makeLibraryPath [ pkgs.libayatana-appindicator ]}"
                  # NVIDIA: https://github.com/tauri-apps/tauri/issues/9394
                  --set-default __NV_DISABLE_EXPLICIT_SYNC 1
                )
              '';

              meta = common.meta // {
                description = "A BitTorrent client";
                mainProgram = "baikor";
              };
            }
          );
        in
        {
          inherit baikor;
          default = baikor;
          downloader = workspaceBinary "downloader";
          dht_node = workspaceBinary "dht_node";
        }
      );

      # `nix develop`: what the app is built with (the toolchain, Node and pnpm, the libraries
      # it links) and what working on it wants beside that.
      devShells = forEachSystem (
        pkgs:
        let
          inherit (pkgs.stdenv.hostPlatform) isLinux system;
          inherit (self.packages.${system}) baikor;
        in
        {
          # `inputsFrom` brings a package's inputs and not the environment it was built in, so
          # the shell is made in `stdenvOf` itself, to link with mold as the packages do.
          default =
            ((craneOf pkgs).devShell.override {
              mkShell = pkgs.mkShell.override { stdenv = stdenvOf pkgs; };
            })
            (
            {
              inputsFrom = [ baikor ];
              packages = [ pkgs.rust-analyzer ];
              # The flags the packages are built with, and for their reason: .cargo/config.toml
              # names the mold at /usr/bin, which is there on some machines and not in here.
              # The flags differ from that file's, so a `target` built outside the shell is
              # built again inside it, and the other way round.
              inherit (baikor) RUSTFLAGS;
            }
            // lib.optionalAttrs isLinux {
              inherit (baikor) CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER;
              # What the wrapper gives the installed app, for one run from `target`: the tray
              # icon's library, opened by name, and the window's TLS and settings.
              LD_LIBRARY_PATH = lib.makeLibraryPath [ pkgs.libayatana-appindicator ];
              GIO_EXTRA_MODULES = "${pkgs.glib-networking}/lib/gio/modules";
              shellHook = ''
                export XDG_DATA_DIRS="${pkgs.gsettings-desktop-schemas}/share/gsettings-schemas/${pkgs.gsettings-desktop-schemas.name}:${pkgs.gtk3}/share/gsettings-schemas/${pkgs.gtk3.name}''${XDG_DATA_DIRS:+:$XDG_DATA_DIRS}"
              '';
            }
          );
        }
      );
    };
}
