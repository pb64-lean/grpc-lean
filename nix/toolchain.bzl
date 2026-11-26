"""Use the project's Nix compiler closure for every C ABI adapter."""

load("@rules_nixpkgs_cc//:cc.bzl", "nixpkgs_cc_configure")
load("@rules_nixpkgs_core//:nixpkgs.bzl", "nixpkgs_local_repository")

def _native_cc_impl(_ctx):
    nixpkgs_local_repository(
        name = "native_nixpkgs",
        nix_file = Label("//nix:toolchain.nix"),
        nix_file_deps = [
            Label("//nix:default.nix"),
            Label("//nix:lean-overlay.nix"),
            Label("//nix:sources.json"),
        ],
    )
    nixpkgs_cc_configure(
        name = "nix_cc",
        repository = "@native_nixpkgs",
        register = False,
        cc_std = "c++17",
    )

native_cc = module_extension(implementation = _native_cc_impl)
